package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Barnyvic/api-traffic-replay-system/internal/admin"
	"github.com/Barnyvic/api-traffic-replay-system/internal/config"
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
		addr          = env.String("API_ADDR", ":8081")
		databaseURL   = env.Required("DATABASE_URL")
		adminToken    = env.Required("ADMIN_TOKEN")
		runMigrations = env.Bool("RUN_MIGRATIONS", true)
	)
	if err := env.Err(); err != nil {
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

	adminHandler, err := admin.New(admin.Config{
		Captures: storage.NewCaptureRepo(pool),
		Token:    adminToken,
		Logger:   logger,
	})
	if err != nil {
		return err
	}

	mux := server.NewMux()
	mux.Handle("/admin/v1/", adminHandler)

	return server.Run(ctx, "api", addr, mux, logger)
}
