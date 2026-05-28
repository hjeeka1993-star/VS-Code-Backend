package store

import (
	"context"
	"errors"

	"github.com/omnifiber/order-intake-backend/internal/domain"
)

// ListQueues returns all queues, sorted by id.
func (s *Store) ListQueues(ctx context.Context) ([]domain.Queue, error) {
	rows, err := s.pool.Query(ctx,
		`select id, name, coalesce(market, '') from queues order by id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var qs []domain.Queue
	for rows.Next() {
		var q domain.Queue
		if err := rows.Scan(&q.ID, &q.Name, &q.Market); err != nil {
			return nil, err
		}
		qs = append(qs, q)
	}
	return qs, rows.Err()
}

// GetQueue returns one queue or ErrNotFound.
func (s *Store) GetQueue(ctx context.Context, id string) (domain.Queue, error) {
	var q domain.Queue
	err := s.pool.QueryRow(ctx,
		`select id, name, coalesce(market, '') from queues where id = $1`, id).
		Scan(&q.ID, &q.Name, &q.Market)
	if err != nil {
		return domain.Queue{}, notFound(err)
	}
	return q, nil
}

// FindQueueByMarket returns the queue for a given market, if one exists.
// (Reserved for future per-market routing — Phase 1 routes everything to "default".)
func (s *Store) FindQueueByMarket(ctx context.Context, market string) (domain.Queue, bool, error) {
	var q domain.Queue
	err := s.pool.QueryRow(ctx,
		`select id, name, coalesce(market, '') from queues where market = $1 limit 1`, market).
		Scan(&q.ID, &q.Name, &q.Market)
	if err != nil {
		if errors.Is(notFound(err), ErrNotFound) {
			return domain.Queue{}, false, nil
		}
		return domain.Queue{}, false, err
	}
	return q, true, nil
}

// UpsertQueue inserts a queue, ignoring duplicates.
func (s *Store) UpsertQueue(ctx context.Context, q domain.Queue) error {
	var market *string
	if q.Market != "" {
		market = &q.Market
	}
	_, err := s.pool.Exec(ctx,
		`insert into queues (id, name, market) values ($1, $2, $3)
		 on conflict (id) do nothing`,
		q.ID, q.Name, market)
	return err
}
