package store

import (
	"context"

	"github.com/omnifiber/order-intake-backend/internal/domain"
)

// CreateCommunication inserts one row recording an email/SMS attempt.
func (s *Store) CreateCommunication(ctx context.Context, c domain.Communication) error {
	var orderID *string
	if c.OrderID != "" {
		orderID = &c.OrderID
	}
	var subject *string
	if c.Subject != "" {
		subject = &c.Subject
	}
	var msgID *string
	if c.ProviderMessageID != "" {
		msgID = &c.ProviderMessageID
	}
	_, err := s.pool.Exec(ctx,
		`insert into communications (id, case_id, order_id, channel, direction, recipient, subject, body, status, provider_message_id)
		 values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		c.ID, c.CaseID, orderID, c.Channel, c.Direction, c.Recipient, subject, c.Body, c.Status, msgID)
	return err
}

// ListCommunicationsByCase returns the full history for a case, oldest first.
func (s *Store) ListCommunicationsByCase(ctx context.Context, caseID string) ([]domain.Communication, error) {
	rows, err := s.pool.Query(ctx,
		`select id, case_id, coalesce(order_id, ''), channel, direction, recipient,
		        coalesce(subject, ''), body, status, coalesce(provider_message_id, ''), created_at
		 from communications where case_id = $1 order by created_at asc`, caseID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []domain.Communication
	for rows.Next() {
		var c domain.Communication
		if err := rows.Scan(&c.ID, &c.CaseID, &c.OrderID, &c.Channel, &c.Direction,
			&c.Recipient, &c.Subject, &c.Body, &c.Status, &c.ProviderMessageID, &c.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
