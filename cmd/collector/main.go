package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/collector"
	"github.com/Barnyvic/api-traffic-replay-system/internal/config"
	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
	"github.com/Barnyvic/api-traffic-replay-system/internal/server"
	"github.com/Barnyvic/api-traffic-replay-system/internal/storage"
)

const opsPrefix = "/__replayflow/"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("collector stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	env := config.FromOS()
	var (
		addr          = env.String("COLLECTOR_ADDR", ":8080")
		upstreamRaw   = env.Required("UPSTREAM_URL")
		databaseURL   = env.Required("DATABASE_URL")
		serviceName   = env.String("SERVICE_NAME", "unknown")
		environment   = env.String("ENVIRONMENT_NAME", "local")
		maxBody       = env.Int64("MAX_BODY_BYTES", collector.DefaultMaxBodyBytes)
		queueSize     = env.Int("CAPTURE_QUEUE_SIZE", 1000)
		workers       = env.Int("CAPTURE_WORKERS", 4)
		exposeID      = env.Bool("EXPOSE_CAPTURE_ID", false)
		upstreamWait  = env.Duration("UPSTREAM_TIMEOUT", collector.DefaultResponseHeaderTimeout)
		runMigrations = env.Bool("RUN_MIGRATIONS", true)
	)
	if err := env.Err(); err != nil {
		return err
	}
	upstream, err := url.Parse(upstreamRaw)
	if err != nil {
		return err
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

	pipeline, err := capture.NewPipeline(capture.Options{
		Store:     storage.NewCaptureRepo(pool),
		Policy:    sanitization.Default(),
		Logger:    logger,
		QueueSize: queueSize,
		Workers:   workers,
	})
	if err != nil {
		return err
	}

	proxy, err := collector.New(collector.Config{
		Upstream:              upstream,
		Sink:                  pipeline,
		ServiceName:           serviceName,
		Environment:           environment,
		MaxBodyBytes:          maxBody,
		ResponseHeaderTimeout: upstreamWait,
		ExposeCaptureID:       exposeID,
		Logger:                logger,
	})
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+opsPrefix+"healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("GET "+opsPrefix+"stats", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(pipeline.Stats())
	})
	mux.Handle("/", proxy)

	serveErr := server.Run(ctx, "collector", addr, mux, logger)

	drainCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	closeErr := pipeline.Close(drainCtx)
	if closeErr != nil {
		logger.Warn("captures may have been lost on shutdown", "error", closeErr)
	}
	s := pipeline.Stats()
	logger.Info("capture pipeline closed", "stored", s.Stored, "dropped", s.Dropped, "failed", s.Failed)

	return errors.Join(serveErr, closeErr)
}
