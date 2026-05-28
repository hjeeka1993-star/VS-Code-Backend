package http

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/omnifiber/order-intake-backend/internal/domain"
	"github.com/omnifiber/order-intake-backend/internal/events"
	"github.com/omnifiber/order-intake-backend/internal/store"
)

// listQueues — GET /v1/queues
func (a *API) listQueues(w http.ResponseWriter, r *http.Request) {
	qs, err := a.store.ListQueues(r.Context())
	if err != nil {
		a.log.Error("list queues failed", "err", err)
		writeError(w, http.StatusInternalServerError, "list queues failed")
		return
	}
	out := make([]map[string]any, 0, len(qs))
	for _, q := range qs {
		out = append(out, map[string]any{"id": q.ID, "name": q.Name, "market": q.Market})
	}
	writeJSON(w, http.StatusOK, out)
}

// listCasesInQueue — GET /v1/queues/{id}/cases  (defaults to status=OPEN)
func (a *API) listCasesInQueue(w http.ResponseWriter, r *http.Request) {
	queueID := chi.URLParam(r, "id")
	status := r.URL.Query().Get("status")
	if status == "" {
		status = string(domain.CaseStatusOpen)
	}
	cases, err := a.store.ListCases(r.Context(), status, queueID, "")
	if err != nil {
		a.log.Error("list cases in queue failed", "err", err)
		writeError(w, http.StatusInternalServerError, "list cases failed")
		return
	}
	writeJSON(w, http.StatusOK, casesToResponse(cases))
}

// listCases — GET /v1/cases?status=OPEN&queueId=...&orderId=...
func (a *API) listCases(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	cases, err := a.store.ListCases(r.Context(), q.Get("status"), q.Get("queueId"), q.Get("orderId"))
	if err != nil {
		a.log.Error("list cases failed", "err", err)
		writeError(w, http.StatusInternalServerError, "list cases failed")
		return
	}
	writeJSON(w, http.StatusOK, casesToResponse(cases))
}

// getCase — GET /v1/cases/{id} (also embeds communications)
func (a *API) getCase(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	c, err := a.store.GetCase(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "case not found")
		return
	}
	if err != nil {
		a.log.Error("get case failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	comms, _ := a.store.ListCommunicationsByCase(r.Context(), id)
	resp := caseToResponse(c)
	resp["communications"] = commsToResponse(comms)
	writeJSON(w, http.StatusOK, resp)
}

// getCaseCommunications — GET /v1/cases/{id}/communications
func (a *API) getCaseCommunications(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	comms, err := a.store.ListCommunicationsByCase(r.Context(), id)
	if err != nil {
		a.log.Error("list communications failed", "err", err)
		writeError(w, http.StatusInternalServerError, "list communications failed")
		return
	}
	writeJSON(w, http.StatusOK, commsToResponse(comms))
}

// closeCase — POST /v1/cases/{id}/close
func (a *API) closeCase(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	ctx := r.Context()
	c, err := a.store.GetCase(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "case not found")
		return
	}
	if err != nil {
		a.log.Error("get case failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	if !c.Status.CanTransitionTo(domain.CaseStatusClosed) {
		writeError(w, http.StatusUnprocessableEntity, "case cannot be closed from "+string(c.Status))
		return
	}
	now := time.Now()
	if err := a.store.UpdateCaseStatus(ctx, id, domain.CaseStatusClosed, &now); err != nil {
		a.log.Error("close case failed", "err", err)
		writeError(w, http.StatusInternalServerError, "could not close case")
		return
	}
	if err := a.pub.Publish(ctx, events.TopicCaseClosed, c.CustomerID, events.CaseClosed{CaseID: id, ClosedAt: now}); err != nil {
		// Row already updated; log and continue (frontend can re-fetch).
		a.log.Error("publish case.closed failed", "err", err, "case_id", id)
	}
	a.log.Info("case closed", "case_id", id)
	writeJSON(w, http.StatusOK, map[string]any{"caseId": id, "status": "CLOSED", "closedAt": now})
}

// assignCase — POST /v1/cases/{id}/assign  body: {"queueId":"..."}
func (a *API) assignCase(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	var body struct {
		QueueID string `json:"queueId"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.QueueID == "" {
		writeError(w, http.StatusBadRequest, "queueId is required")
		return
	}
	if _, err := a.store.GetQueue(r.Context(), body.QueueID); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusBadRequest, "unknown queue")
		return
	} else if err != nil {
		a.log.Error("get queue failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	prev, err := a.store.GetCase(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "case not found")
		return
	}
	if err != nil {
		a.log.Error("get case failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	if err := a.store.SetCaseQueue(r.Context(), id, body.QueueID); err != nil {
		a.log.Error("assign case failed", "err", err)
		writeError(w, http.StatusInternalServerError, "could not assign case")
		return
	}
	a.log.Info("case assigned", "case_id", id, "from", prev.QueueID, "to", body.QueueID)
	writeJSON(w, http.StatusOK, map[string]any{
		"caseId":          id,
		"queueId":         body.QueueID,
		"previousQueueId": prev.QueueID,
	})
}

// --- response helpers ---

func caseToResponse(c domain.Case) map[string]any {
	return map[string]any{
		"caseId":      c.ID,
		"caseType":    c.CaseType,
		"orderId":     c.OrderID,
		"customerId":  c.CustomerID,
		"queueId":     c.QueueID,
		"status":      string(c.Status),
		"priority":    string(c.Priority),
		"subject":     c.Subject,
		"description": c.Description,
		"createdAt":   c.CreatedAt,
		"updatedAt":   c.UpdatedAt,
		"slaDueAt":    c.SLADueAt,
		"escalatedAt": c.EscalatedAt,
		"closedAt":    c.ClosedAt,
	}
}

func casesToResponse(cs []domain.Case) []map[string]any {
	out := make([]map[string]any, 0, len(cs))
	for _, c := range cs {
		out = append(out, caseToResponse(c))
	}
	return out
}

func commsToResponse(comms []domain.Communication) []map[string]any {
	out := make([]map[string]any, 0, len(comms))
	for _, c := range comms {
		out = append(out, map[string]any{
			"id":                c.ID,
			"caseId":            c.CaseID,
			"orderId":           c.OrderID,
			"channel":           c.Channel,
			"direction":         c.Direction,
			"recipient":         c.Recipient,
			"subject":           c.Subject,
			"body":              c.Body,
			"status":            c.Status,
			"providerMessageId": c.ProviderMessageID,
			"createdAt":         c.CreatedAt,
		})
	}
	return out
}
