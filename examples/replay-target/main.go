package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Barnyvic/api-traffic-replay-system/examples/internal/demoapi"
	"github.com/Barnyvic/api-traffic-replay-system/internal/server"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := os.Getenv("REPLAY_TARGET_ADDR")
	if addr == "" {
		addr = ":9001"
	}
	if err := server.Run(ctx, "replay-target", addr, demoapi.New(demoapi.Target), logger); err != nil {
		logger.Error("replay-target stopped", "error", err)
		os.Exit(1)
	}
}
