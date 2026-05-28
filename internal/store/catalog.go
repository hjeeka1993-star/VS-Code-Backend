package store

import (
	"context"

	"github.com/google/uuid"
	"github.com/omnifiber/order-intake-backend/internal/domain"
)

// ListPlans returns all plans, cheapest first.
func (s *Store) ListPlans(ctx context.Context) ([]domain.Plan, error) {
	rows, err := s.pool.Query(ctx,
		`select plan_id, name, price_cents from plans order by price_cents`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var plans []domain.Plan
	for rows.Next() {
		var p domain.Plan
		if err := rows.Scan(&p.PlanID, &p.Name, &p.PriceCents); err != nil {
			return nil, err
		}
		plans = append(plans, p)
	}
	return plans, rows.Err()
}

// GetPlan returns one plan or ErrNotFound.
func (s *Store) GetPlan(ctx context.Context, planID string) (domain.Plan, error) {
	var p domain.Plan
	err := s.pool.QueryRow(ctx,
		`select plan_id, name, price_cents from plans where plan_id = $1`, planID).
		Scan(&p.PlanID, &p.Name, &p.PriceCents)
	if err != nil {
		return domain.Plan{}, notFound(err)
	}
	return p, nil
}

// UpsertPlan inserts a plan, ignoring it if the plan_id already exists.
func (s *Store) UpsertPlan(ctx context.Context, p domain.Plan) error {
	_, err := s.pool.Exec(ctx,
		`insert into plans (plan_id, name, price_cents) values ($1, $2, $3)
		 on conflict (plan_id) do nothing`,
		p.PlanID, p.Name, p.PriceCents)
	return err
}

// GetAgent returns one agent or ErrNotFound.
func (s *Store) GetAgent(ctx context.Context, agentID string) (domain.Agent, error) {
	var a domain.Agent
	err := s.pool.QueryRow(ctx,
		`select agent_id, name from agents where agent_id = $1`, agentID).
		Scan(&a.AgentID, &a.Name)
	if err != nil {
		return domain.Agent{}, notFound(err)
	}
	return a, nil
}

// UpsertAgent inserts an agent, ignoring duplicates.
func (s *Store) UpsertAgent(ctx context.Context, a domain.Agent) error {
	_, err := s.pool.Exec(ctx,
		`insert into agents (agent_id, name) values ($1, $2)
		 on conflict (agent_id) do nothing`, a.AgentID, a.Name)
	return err
}

// FindAddressByLine looks up an address by its full text line.
func (s *Store) FindAddressByLine(ctx context.Context, line string) (domain.Address, error) {
	var a domain.Address
	err := s.pool.QueryRow(ctx,
		`select id, line, market, serviceable, address_type, coalesce(roe, '')
		 from addresses where line = $1`, line).
		Scan(&a.ID, &a.Line, &a.Market, &a.Serviceable, &a.AddressType, &a.ROE)
	if err != nil {
		return domain.Address{}, notFound(err)
	}
	return a, nil
}

// UpsertAddress inserts an address (generating a UUID if needed), ignoring
// duplicates by line. A blank ROE is stored as SQL NULL.
func (s *Store) UpsertAddress(ctx context.Context, a domain.Address) error {
	if a.ID == "" {
		a.ID = uuid.NewString()
	}
	var roe *string
	if a.ROE != "" {
		roe = &a.ROE
	}
	_, err := s.pool.Exec(ctx,
		`insert into addresses (id, line, market, serviceable, address_type, roe)
		 values ($1, $2, $3, $4, $5, $6)
		 on conflict (line) do nothing`,
		a.ID, a.Line, a.Market, a.Serviceable, a.AddressType, roe)
	return err
}
