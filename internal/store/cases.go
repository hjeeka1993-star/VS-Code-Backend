package store

import (
	"context"
	"fmt"
	"time"

	"github.com/omnifiber/order-intake-backend/internal/domain"
)

// Column list shared by all case reads. coalesce(...::text, '') turns nullable
// text/uuid columns into empty strings so simple `var s string` scanning works.
const caseSelect = `select id, case_type,
	coalesce(order_id, ''), coalesce(customer_id::text, ''),
	queue_id, status, priority, subject, coalesce(description, ''),
	created_at, updated_at, sla_due_at, escalated_at, closed_at
	from cases`

func scanCaseInto(row rowScanner) (domain.Case, error) {
	var c domain.Case
	var status, priority string
	var escalatedAt, closedAt *time.Time
	if err := row.Scan(
		&c.ID, &c.CaseType, &c.OrderID, &c.CustomerID,
		&c.QueueID, &status, &priority, &c.Subject, &c.Description,
		&c.CreatedAt, &c.UpdatedAt, &c.SLADueAt, &escalatedAt, &closedAt,
	); err != nil {
		return domain.Case{}, err
	}
	c.Status = domain.CaseStatus(status)
	c.Priority = domain.CasePriority(priority)
	c.EscalatedAt = escalatedAt
	c.ClosedAt = closedAt
	return c, nil
}

// CreateCase inserts a new case row.
func (s *Store) CreateCase(ctx context.Context, c domain.Case) error {
	var orderID *string
	if c.OrderID != "" {
		orderID = &c.OrderID
	}
	var customerID *string
	if c.CustomerID != "" {
		customerID = &c.CustomerID
	}
	_, err := s.pool.Exec(ctx,
		`insert into cases (id, case_type, order_id, customer_id, queue_id, status, priority, subject, description, sla_due_at)
		 values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		c.ID, c.CaseType, orderID, customerID, c.QueueID,
		string(c.Status), string(c.Priority), c.Subject, nullable(c.Description), c.SLADueAt)
	return err
}

// GetCase returns one case or ErrNotFound.
func (s *Store) GetCase(ctx context.Context, id string) (domain.Case, error) {
	c, err := scanCaseInto(s.pool.QueryRow(ctx, caseSelect+` where id = $1`, id))
	if err != nil {
		return domain.Case{}, notFound(err)
	}
	return c, nil
}

// ListCases returns cases matching optional filters; pass "" to skip a filter.
func (s *Store) ListCases(ctx context.Context, status, queueID, orderID string) ([]domain.Case, error) {
	q := caseSelect + ` where 1=1`
	var args []any
	n := 1
	if status != "" {
		q += fmt.Sprintf(" and status = $%d", n)
		args = append(args, status)
		n++
	}
	if queueID != "" {
		q += fmt.Sprintf(" and queue_id = $%d", n)
		args = append(args, queueID)
		n++
	}
	if orderID != "" {
		q += fmt.Sprintf(" and order_id = $%d", n)
		args = append(args, orderID)
		n++
	}
	q += ` order by created_at desc`

	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []domain.Case
	for rows.Next() {
		c, err := scanCaseInto(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ListEscalatableCases returns open/in-progress cases whose SLA has passed and
// that have not yet been escalated. Used by the SLA ticker in the worker.
func (s *Store) ListEscalatableCases(ctx context.Context) ([]domain.Case, error) {
	rows, err := s.pool.Query(ctx, caseSelect+`
		where status not in ('CLOSED','CANCELLED')
		  and escalated_at is null
		  and sla_due_at < now()
		order by sla_due_at asc
		limit 100`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []domain.Case
	for rows.Next() {
		c, err := scanCaseInto(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// UpdateCaseStatus changes a case's status (and optionally sets closed_at).
func (s *Store) UpdateCaseStatus(ctx context.Context, id string, status domain.CaseStatus, closedAt *time.Time) error {
	_, err := s.pool.Exec(ctx,
		`update cases set status = $1, closed_at = $2, updated_at = now() where id = $3`,
		string(status), closedAt, id)
	return err
}

// SetCaseEscalated stamps escalated_at = t. Called once per case by the SLA ticker.
func (s *Store) SetCaseEscalated(ctx context.Context, id string, t time.Time) error {
	_, err := s.pool.Exec(ctx,
		`update cases set escalated_at = $1, updated_at = now() where id = $2`, t, id)
	return err
}

// SetCaseQueue moves a case to a different queue.
func (s *Store) SetCaseQueue(ctx context.Context, id, queueID string) error {
	_, err := s.pool.Exec(ctx,
		`update cases set queue_id = $1, updated_at = now() where id = $2`, queueID, id)
	return err
}
