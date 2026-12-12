package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/admin"
	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/collection"
	"github.com/Barnyvic/api-traffic-replay-system/internal/comparator"
	"github.com/Barnyvic/api-traffic-replay-system/internal/config"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/replay"
	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
	"github.com/Barnyvic/api-traffic-replay-system/internal/server"
	"github.com/Barnyvic/api-traffic-replay-system/internal/storage"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("api stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	env := config.FromOS()
	var (
		addr            = env.String("API_ADDR", ":8081")
		databaseURL     = env.Required("DATABASE_URL")
		adminToken      = env.Required("ADMIN_TOKEN")
		runMigrations   = env.Bool("RUN_MIGRATIONS", true)
		replayWorkers   = env.Int("REPLAY_WORKERS", 4)
		replayQueue     = env.Int("REPLAY_QUEUE_SIZE", 100)
		maxResponse     = env.Int64("REPLAY_MAX_RESPONSE_BYTES", replay.DefaultMaxResponseBytes)
		allowProduction = env.Bool("ALLOW_PRODUCTION_REPLAY", false)
		ignoreRaw       = env.String("COMPARE_IGNORE_PATHS", "")
		maxConcurrency  = env.Int("REPLAY_MAX_CONCURRENCY", replay.DefaultMaxConcurrency)
	)
	if err := env.Err(); err != nil {
		return err
	}
	ignorePaths, err := comparator.ParsePaths(strings.Split(ignoreRaw, ","))
	if err != nil {
		return fmt.Errorf("COMPARE_IGNORE_PATHS: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if runMigrations {
		if err := storage.Migrate(databaseURL); err != nil {
			return err
		}
	}
	pool, err := storage.Open(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	captures := storage.NewCaptureRepo(pool)
	collections := collection.NewService(storage.NewCollectionRepo(pool), capture.NewID)
	envRepo := storage.NewEnvironmentRepo(pool)
	environments := environment.NewService(envRepo, allowProduction, capture.NewID)
	if allowProduction {
		logger.Warn("ALLOW_PRODUCTION_REPLAY is on: production environments can be enabled as replay targets")
	}

	policy := sanitization.Default()
	replays, err := replay.NewService(replay.ServiceConfig{
		Repo:      storage.NewReplayRepo(pool),
		Envs:      envRepo,
		Captures:  captures,
		Creds:     environment.EnvCredentials{},
		Engine:    replay.NewEngine(policy, maxResponse),
		Policy:    policy,
		Logger:    logger,
		Workers:   replayWorkers,
		QueueSize: replayQueue,

		IgnorePaths:    ignorePaths,
		Collections:    collections,
		MaxConcurrency: maxConcurrency,
	})
	if err != nil {
		return err
	}
	if n, err := replays.RecoverInterrupted(ctx); err != nil {
		return err
	} else if n > 0 {
		logger.Warn("marked replay jobs left over from a previous run as failed", "jobs", n)
	}

	adminHandler, err := admin.New(admin.Config{
		Captures:     captures,
		Environments: environments,
		Replays:      replays,
		Collections:  collections,
		Token:        adminToken,
		Logger:       logger,
	})
	if err != nil {
		return err
	}

	mux := server.NewMux()
	mux.Handle("/admin/v1/", adminHandler)

	serveErr := server.Run(ctx, "api", addr, mux, logger)

	drain, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	closeErr := replays.Close(drain)
	if closeErr != nil {
		logger.Warn("replay jobs were interrupted on shutdown", "error", closeErr)
	}
	return errors.Join(serveErr, closeErr)
}
