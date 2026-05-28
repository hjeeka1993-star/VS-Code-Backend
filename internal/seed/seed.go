// Package seed loads sample data from testdata/*.json into the database.
// It is idempotent: running it twice inserts nothing the second time.
package seed

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/omnifiber/order-intake-backend/internal/domain"
	"github.com/omnifiber/order-intake-backend/internal/store"
)

// These structs mirror the JSON files in testdata/.
type addressJSON struct {
	Line        string `json:"line"`
	Market      string `json:"market"`
	Serviceable bool   `json:"serviceable"`
	AddressType string `json:"addressType"`
	ROE         string `json:"roe"`
}

type planJSON struct {
	PlanID     string `json:"planId"`
	Name       string `json:"name"`
	PriceCents int    `json:"priceCents"`
}

type agentJSON struct {
	AgentID string `json:"agentId"`
	Name    string `json:"name"`
}

type queueJSON struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Market string `json:"market"`
}

// Run reads the JSON files in dir and upserts them into the database.
func Run(ctx context.Context, st *store.Store, dir string, logger *slog.Logger) error {
	var addresses []addressJSON
	if err := readJSON(filepath.Join(dir, "addresses.json"), &addresses); err != nil {
		return err
	}
	for _, a := range addresses {
		if err := st.UpsertAddress(ctx, domain.Address{
			Line: a.Line, Market: a.Market, Serviceable: a.Serviceable,
			AddressType: a.AddressType, ROE: a.ROE,
		}); err != nil {
			return err
		}
	}
	logger.Info("seeded addresses", "count", len(addresses))

	var plans []planJSON
	if err := readJSON(filepath.Join(dir, "plans.json"), &plans); err != nil {
		return err
	}
	for _, p := range plans {
		if err := st.UpsertPlan(ctx, domain.Plan{PlanID: p.PlanID, Name: p.Name, PriceCents: p.PriceCents}); err != nil {
			return err
		}
	}
	logger.Info("seeded plans", "count", len(plans))

	var agents []agentJSON
	if err := readJSON(filepath.Join(dir, "agents.json"), &agents); err != nil {
		return err
	}
	for _, a := range agents {
		if err := st.UpsertAgent(ctx, domain.Agent{AgentID: a.AgentID, Name: a.Name}); err != nil {
			return err
		}
	}
	logger.Info("seeded agents", "count", len(agents))

	// queues.json was added with the case-management feature; tolerate missing
	// to keep seed runnable on older databases.
	var queues []queueJSON
	if err := readJSON(filepath.Join(dir, "queues.json"), &queues); err == nil {
		for _, q := range queues {
			if err := st.UpsertQueue(ctx, domain.Queue{ID: q.ID, Name: q.Name, Market: q.Market}); err != nil {
				return err
			}
		}
		logger.Info("seeded queues", "count", len(queues))
	} else {
		logger.Info("queues.json not present; skipping queue seed")
	}
	return nil
}

func readJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}
