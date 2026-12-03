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

	addr := os.Getenv("SOURCE_API_ADDR")
	if addr == "" {
		addr = ":9000"
	}
	if err := server.Run(ctx, "source-api", addr, demoapi.New(demoapi.Source), logger); err != nil {
		logger.Error("source-api stopped", "error", err)
		os.Exit(1)
	}
}
