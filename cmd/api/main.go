// Command api is the HTTP server for the Order Intake Backend.
// Running `go run ./cmd/api` starts it.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"

	"github.com/omnifiber/order-intake-backend/internal/config"
	"github.com/omnifiber/order-intake-backend/internal/events"
	httpapi "github.com/omnifiber/order-intake-backend/internal/http"
	"github.com/omnifiber/order-intake-backend/internal/store"
)

func main() {
	// Structured JSON logger (stdlib slog), as the spec requires.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	// 1) Load settings from the environment (with local-dev defaults).
	cfg, err := config.Load()
	if err != nil {
		logger.Error("config load failed", "err", err)
		os.Exit(1)
	}

	// 2) Connect to Postgres.
	ctx := context.Background()
	st, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("database connect failed", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	// 3) Create the Kafka publisher.
	pub := events.NewPublisher(cfg.KafkaBrokers)
	defer pub.Close()

	// 4) Build the API (handlers + router) and start serving.
	api := httpapi.New(st, pub, logger, cfg)

	addr := ":" + cfg.Port
	logger.Info("API server starting", "addr", addr)
	if err := http.ListenAndServe(addr, api.Router()); err != nil {
		logger.Error("server stopped", "err", err)
		os.Exit(1)
	}
}
