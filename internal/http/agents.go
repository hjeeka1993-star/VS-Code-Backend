package http

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/omnifiber/order-intake-backend/internal/store"
)

// getAgent looks up an agent/technician by id, e.g. 100010 -> Prasanna Kadali.
func (a *API) getAgent(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id") // read {id} from the URL path
	agent, err := a.store.GetAgent(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "agent not found")
		return
	}
	if err != nil {
		a.log.Error("agent lookup failed", "err", err)
		writeError(w, http.StatusInternalServerError, "lookup failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"agentId": agent.AgentID,
		"name":    agent.Name,
	})
}
