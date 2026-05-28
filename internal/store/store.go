// Package store contains every database query. The rule (from AGENTS.md) is that
// NO SQL lives outside this package.
package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotFound is returned when a row does not exist. Handlers map it to 404/400.
var ErrNotFound = errors.New("not found")

// Store wraps a Postgres connection pool and exposes typed query methods.
type Store struct {
	pool *pgxpool.Pool
}

// Connect opens a connection pool and verifies the database is reachable.
func Connect(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// Close releases all connections in the pool.
func (s *Store) Close() { s.pool.Close() }

// notFound converts pgx's "no rows" error into our ErrNotFound sentinel so the
// rest of the app doesn't have to know about pgx internals.
func notFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}
