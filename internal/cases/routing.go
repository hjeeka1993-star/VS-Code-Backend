// Package cases holds case-domain helpers that don't fit in `domain` (because
// they need to query the store) or in the worker.
//
// (Folder is `cases/` because `case` is a Go reserved word and can't be a
// package name.)
package cases

import (
	"context"

	"github.com/omnifiber/order-intake-backend/internal/store"
)

// RouteByMarket returns the queue id a new case should land in.
//
// Phase 1 (current): everything goes to the single "default" queue.
// Phase 2 (future): swap the body for `st.FindQueueByMarket(ctx, market)` and
// the signature already supports it — call sites won't change.
func RouteByMarket(ctx context.Context, st *store.Store, market string) string {
	_ = ctx
	_ = st
	_ = market
	return "default"
}
