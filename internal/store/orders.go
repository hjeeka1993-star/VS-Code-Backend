package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/omnifiber/order-intake-backend/internal/domain"
)

// orderSelect is the column list shared by all order reads. coalesce gives an
// empty JSON object instead of NULL so scanning never fails.
const orderSelect = `select id, customer_id, address_id, plan_id, agent_id, status,
	coalesce(fulfillment, '{}'::jsonb), created_at, updated_at from orders`

// rowScanner is satisfied by both pgx.Row (one row) and pgx.Rows (many rows),
// so a single scan helper works for both.
type rowScanner interface {
	Scan(dest ...any) error
}

func scanOrderInto(row rowScanner) (domain.Order, error) {
	var o domain.Order
	var status string
	var fulfillment []byte
	if err := row.Scan(&o.ID, &o.CustomerID, &o.AddressID, &o.PlanID, &o.AgentID,
		&status, &fulfillment, &o.CreatedAt, &o.UpdatedAt); err != nil {
		return domain.Order{}, err
	}
	o.Status = domain.OrderStatus(status)
	if len(fulfillment) > 0 {
		_ = json.Unmarshal(fulfillment, &o.Fulfillment)
	}
	return o, nil
}

// CreateOrder inserts an order. fulfillment is stored as JSONB.
func (s *Store) CreateOrder(ctx context.Context, o domain.Order) error {
	fulfillment, err := json.Marshal(o.Fulfillment)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx,
		`insert into orders (id, customer_id, address_id, plan_id, agent_id, status, fulfillment)
		 values ($1, $2, $3, $4, $5, $6, $7)`,
		o.ID, o.CustomerID, o.AddressID, o.PlanID, o.AgentID, string(o.Status), string(fulfillment))
	return err
}

// OrderExists reports whether an order id is already taken (collision check).
func (s *Store) OrderExists(ctx context.Context, id string) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx, `select exists(select 1 from orders where id = $1)`, id).Scan(&exists)
	return exists, err
}

// GetOrder returns one order or ErrNotFound.
func (s *Store) GetOrder(ctx context.Context, id string) (domain.Order, error) {
	o, err := scanOrderInto(s.pool.QueryRow(ctx, orderSelect+` where id = $1`, id))
	if err != nil {
		return domain.Order{}, notFound(err)
	}
	return o, nil
}

// GetOrdersByCustomer returns all orders for a customer, newest first.
func (s *Store) GetOrdersByCustomer(ctx context.Context, customerID string) ([]domain.Order, error) {
	rows, err := s.pool.Query(ctx, orderSelect+` where customer_id = $1 order by created_at desc`, customerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []domain.Order
	for rows.Next() {
		o, err := scanOrderInto(rows)
		if err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}
	return orders, rows.Err()
}

// UpdateOrderStatus sets a new status and bumps updated_at.
func (s *Store) UpdateOrderStatus(ctx context.Context, id string, status domain.OrderStatus) error {
	_, err := s.pool.Exec(ctx,
		`update orders set status = $1, updated_at = now() where id = $2`, string(status), id)
	return err
}

// CreateWorkOrder inserts a work order.
func (s *Store) CreateWorkOrder(ctx context.Context, w domain.WorkOrder) error {
	_, err := s.pool.Exec(ctx,
		`insert into work_orders (id, order_id, job_type, skedulo_status, scheduled_at)
		 values ($1, $2, $3, $4, $5)`,
		w.ID, w.OrderID, w.JobType, w.SkeduloStatus, w.ScheduledAt)
	return err
}

// GetWorkOrdersByCustomer returns work orders for a customer (joined via orders).
func (s *Store) GetWorkOrdersByCustomer(ctx context.Context, customerID string) ([]domain.WorkOrder, error) {
	rows, err := s.pool.Query(ctx,
		`select w.id, w.order_id, w.job_type, coalesce(w.skedulo_status,''), w.scheduled_at, w.created_at
		 from work_orders w
		 join orders o on o.id = w.order_id
		 where o.customer_id = $1
		 order by w.created_at desc`, customerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var wos []domain.WorkOrder
	for rows.Next() {
		var w domain.WorkOrder
		if err := rows.Scan(&w.ID, &w.OrderID, &w.JobType, &w.SkeduloStatus, &w.ScheduledAt, &w.CreatedAt); err != nil {
			return nil, err
		}
		wos = append(wos, w)
	}
	return wos, rows.Err()
}

// GetIdempotentOrderID returns the order id previously stored for an
// Idempotency-Key, if any.
func (s *Store) GetIdempotentOrderID(ctx context.Context, key string) (string, bool, error) {
	var orderID string
	err := s.pool.QueryRow(ctx, `select order_id from idempotency where key = $1`, key).Scan(&orderID)
	if err != nil {
		if errors.Is(notFound(err), ErrNotFound) {
			return "", false, nil
		}
		return "", false, err
	}
	return orderID, true, nil
}

// SaveIdempotency records the order id created for an Idempotency-Key.
func (s *Store) SaveIdempotency(ctx context.Context, key, orderID string) error {
	_, err := s.pool.Exec(ctx,
		`insert into idempotency (key, order_id) values ($1, $2) on conflict (key) do nothing`, key, orderID)
	return err
}
