package http

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/omnifiber/order-intake-backend/internal/domain"
	"github.com/omnifiber/order-intake-backend/internal/events"
	"github.com/omnifiber/order-intake-backend/internal/store"
)

type createOrderRequest struct {
	CustomerID  string         `json:"customerId"`
	AddressLine string         `json:"addressLine"`
	PlanID      string         `json:"planId"`
	AgentID     string         `json:"agentId"`
	JobType     string         `json:"jobType"`
	Fulfillment map[string]any `json:"fulfillment"`
}

type createOrderResponse struct {
	OrderID string `json:"orderId"`
	Status  string `json:"status"`
}

// createOrder is the heart of the backend. It validates the request against the
// database, writes the order, and only THEN publishes order.created to Kafka.
func (a *API) createOrder(w http.ResponseWriter, r *http.Request) {
	var req createOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	ctx := r.Context()

	// Idempotency: if we've already processed this key, return the same order
	// instead of creating a duplicate (safe retries from the frontend).
	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey != "" {
		if existingID, found, err := a.store.GetIdempotentOrderID(ctx, idemKey); err == nil && found {
			writeJSON(w, http.StatusOK, createOrderResponse{OrderID: existingID, Status: string(domain.StatusPending)})
			return
		}
	}

	// Validate the plan exists and has a sane price.
	plan, err := a.store.GetPlan(ctx, req.PlanID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusBadRequest, "unknown plan")
		return
	} else if err != nil {
		a.log.Error("get plan failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	if plan.PriceCents < 0 {
		writeError(w, http.StatusBadRequest, "plan has invalid price")
		return
	}

	// Validate the agent.
	if _, err := a.store.GetAgent(ctx, req.AgentID); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusBadRequest, "unknown agent")
		return
	} else if err != nil {
		a.log.Error("get agent failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	// Validate the customer.
	if _, err := a.store.GetCustomer(ctx, req.CustomerID); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusBadRequest, "unknown customer")
		return
	} else if err != nil {
		a.log.Error("get customer failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	// Resolve the address and ensure it is serviceable.
	addr, err := a.store.FindAddressByLine(ctx, req.AddressLine)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusBadRequest, "unknown address")
		return
	} else if err != nil {
		a.log.Error("find address failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	if !addr.Serviceable {
		writeError(w, http.StatusUnprocessableEntity, "address is not serviceable")
		return
	}

	// Generate a unique S-XXXXXX id, retrying on the rare collision.
	orderID, err := a.newOrderID(ctx)
	if err != nil {
		a.log.Error("generate order id failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	order := domain.Order{
		ID:          orderID,
		CustomerID:  req.CustomerID,
		AddressID:   addr.ID,
		PlanID:      req.PlanID,
		AgentID:     req.AgentID,
		Status:      domain.StatusPending,
		Fulfillment: req.Fulfillment,
	}
	if err := a.store.CreateOrder(ctx, order); err != nil {
		a.log.Error("create order failed", "err", err)
		writeError(w, http.StatusInternalServerError, "could not create order")
		return
	}
	if idemKey != "" {
		_ = a.store.SaveIdempotency(ctx, idemKey, orderID)
	}

	// Publish AFTER the row is committed. If publishing fails, the order exists,
	// so we log it and return 502 — the frontend can retry with the same
	// Idempotency-Key, which will return this same order.
	jobType := req.JobType
	if jobType == "" {
		jobType = "ResDropInstall"
	}
	evt := events.OrderCreated{
		OrderID:    orderID,
		CustomerID: req.CustomerID,
		PlanID:     req.PlanID,
		AgentID:    req.AgentID,
		JobType:    jobType,
	}
	if err := a.pub.Publish(ctx, events.TopicOrderCreated, req.CustomerID, evt); err != nil {
		a.log.Error("publish order.created failed", "err", err, "order_id", orderID)
		writeError(w, http.StatusBadGateway, "order saved but event publish failed; retry")
		return
	}

	a.log.Info("order created", "order_id", orderID, "customer_id", req.CustomerID, "agent_id", req.AgentID)
	writeJSON(w, http.StatusCreated, createOrderResponse{OrderID: orderID, Status: string(domain.StatusPending)})
}

// newOrderID builds an "S-XXXXXX" id and checks it is unused.
func (a *API) newOrderID(ctx context.Context) (string, error) {
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("S-%06d", rand.Intn(900000)+100000)
		exists, err := a.store.OrderExists(ctx, id)
		if err != nil {
			return "", err
		}
		if !exists {
			return id, nil
		}
	}
	return "", fmt.Errorf("could not generate a unique order id")
}

// getOrdersByCustomer lists a customer's product orders.
func (a *API) getOrdersByCustomer(w http.ResponseWriter, r *http.Request) {
	customerID := chi.URLParam(r, "customerId")
	orders, err := a.store.GetOrdersByCustomer(r.Context(), customerID)
	if err != nil {
		a.log.Error("get orders failed", "err", err)
		writeError(w, http.StatusInternalServerError, "could not load orders")
		return
	}
	writeJSON(w, http.StatusOK, ordersToResponse(orders))
}

// getWorkOrdersByCustomer lists a customer's Skedulo-style work orders.
func (a *API) getWorkOrdersByCustomer(w http.ResponseWriter, r *http.Request) {
	customerID := chi.URLParam(r, "customerId")
	wos, err := a.store.GetWorkOrdersByCustomer(r.Context(), customerID)
	if err != nil {
		a.log.Error("get work orders failed", "err", err)
		writeError(w, http.StatusInternalServerError, "could not load work orders")
		return
	}
	writeJSON(w, http.StatusOK, workOrdersToResponse(wos))
}

// ordersToResponse converts domain orders to a JSON-friendly (camelCase) shape.
func ordersToResponse(orders []domain.Order) []map[string]any {
	out := make([]map[string]any, 0, len(orders))
	for _, o := range orders {
		out = append(out, map[string]any{
			"orderId":     o.ID,
			"customerId":  o.CustomerID,
			"planId":      o.PlanID,
			"agentId":     o.AgentID,
			"status":      string(o.Status),
			"fulfillment": o.Fulfillment,
			"createdAt":   o.CreatedAt,
		})
	}
	return out
}

// workOrdersToResponse converts domain work orders to camelCase JSON.
func workOrdersToResponse(wos []domain.WorkOrder) []map[string]any {
	out := make([]map[string]any, 0, len(wos))
	for _, w := range wos {
		out = append(out, map[string]any{
			"workOrderId":   w.ID,
			"orderId":       w.OrderID,
			"jobType":       w.JobType,
			"skeduloStatus": w.SkeduloStatus,
			"scheduledAt":   w.ScheduledAt,
			"createdAt":     w.CreatedAt,
		})
	}
	return out
}
