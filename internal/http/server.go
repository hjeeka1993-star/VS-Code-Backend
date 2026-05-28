// Package http wires the chi router and HTTP handlers. It depends on store,
// events, domain, and config — but never the other way around.
package http

import (
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"

	"github.com/omnifiber/order-intake-backend/internal/config"
	"github.com/omnifiber/order-intake-backend/internal/events"
	"github.com/omnifiber/order-intake-backend/internal/store"
)

// API bundles everything the handlers need (their "dependencies").
type API struct {
	store *store.Store
	pub   *events.Publisher
	log   *slog.Logger
	cfg   config.Config
}

// New creates an API with its dependencies injected.
func New(st *store.Store, pub *events.Publisher, log *slog.Logger, cfg config.Config) *API {
	return &API{store: st, pub: pub, log: log, cfg: cfg}
}

// Router builds the chi router: middleware first, then every route.
func (a *API) Router() http.Handler {
	r := chi.NewRouter()

	// Middleware runs on every request, in order.
	r.Use(middleware.RequestID) // tag each request with an id
	r.Use(middleware.Logger)    // log method, path, status, duration
	r.Use(middleware.Recoverer) // turn a panic into a clean 500

	// Let the frontend (Vite dev server) call us from the browser.
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins: a.cfg.CORSOrigins,
		AllowedMethods: []string{"GET", "POST", "OPTIONS"},
		AllowedHeaders: []string{"Content-Type", "Idempotency-Key"},
	}))

	// Routes — these match the table in AGENTS.md / DESIGN.md.
	r.Get("/v1/health", a.health)
	r.Post("/v1/serviceability/check", a.checkServiceability)
	r.Get("/v1/agents/{id}", a.getAgent)
	r.Post("/v1/contacts", a.saveContact)
	r.Get("/v1/plans", a.listPlans)
	r.Post("/v1/slots/search", a.searchSlots)
	r.Post("/v1/orders", a.createOrder)
	r.Get("/v1/orders/{customerId}", a.getOrdersByCustomer)
	r.Get("/v1/work-orders/{customerId}", a.getWorkOrdersByCustomer)

	// Case management (added in 0002).
	r.Get("/v1/queues", a.listQueues)
	r.Get("/v1/queues/{id}/cases", a.listCasesInQueue)
	r.Get("/v1/cases", a.listCases)
	r.Get("/v1/cases/{id}", a.getCase)
	r.Get("/v1/cases/{id}/communications", a.getCaseCommunications)
	r.Post("/v1/cases/{id}/close", a.closeCase)
	r.Post("/v1/cases/{id}/assign", a.assignCase)

	return r
}
