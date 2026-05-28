// Command seed loads sample data from testdata/*.json into the database.
// Running `go run ./cmd/seed` populates plans, agents, and addresses.
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/omnifiber/order-intake-backend/internal/config"
	"github.com/omnifiber/order-intake-backend/internal/seed"
	"github.com/omnifiber/order-intake-backend/internal/store"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg, err := config.Load()
	if err != nil {
		logger.Error("config load failed", "err", err)
		os.Exit(1)
	}

	ctx := context.Background()
	st, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("database connect failed", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	if err := seed.Run(ctx, st, "testdata", logger); err != nil {
		logger.Error("seed failed", "err", err)
		os.Exit(1)
	}
	logger.Info("seed complete")
}
