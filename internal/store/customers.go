package store

import (
	"context"

	"github.com/omnifiber/order-intake-backend/internal/domain"
)

// CreateCustomer inserts a new customer row.
func (s *Store) CreateCustomer(ctx context.Context, c domain.Customer) error {
	_, err := s.pool.Exec(ctx,
		`insert into customers (id, name, email, phone) values ($1, $2, $3, $4)`,
		c.ID, c.Name, nullable(c.Email), nullable(c.Phone))
	return err
}

// GetCustomer returns one customer or ErrNotFound.
func (s *Store) GetCustomer(ctx context.Context, id string) (domain.Customer, error) {
	var c domain.Customer
	err := s.pool.QueryRow(ctx,
		`select id, name, coalesce(email,''), coalesce(phone,'') from customers where id = $1`, id).
		Scan(&c.ID, &c.Name, &c.Email, &c.Phone)
	if err != nil {
		return domain.Customer{}, notFound(err)
	}
	return c, nil
}

// nullable turns an empty string into a SQL NULL pointer.
func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
