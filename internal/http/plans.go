package http

import "net/http"

type planResponse struct {
	PlanID     string `json:"planId"`
	Name       string `json:"name"`
	PriceCents int    `json:"priceCents"`
}

// listPlans returns the catalog of internet plans.
func (a *API) listPlans(w http.ResponseWriter, r *http.Request) {
	plans, err := a.store.ListPlans(r.Context())
	if err != nil {
		a.log.Error("list plans failed", "err", err)
		writeError(w, http.StatusInternalServerError, "could not list plans")
		return
	}
	// Convert domain types to the JSON shape the frontend expects.
	out := make([]planResponse, 0, len(plans))
	for _, p := range plans {
		out = append(out, planResponse{PlanID: p.PlanID, Name: p.Name, PriceCents: p.PriceCents})
	}
	writeJSON(w, http.StatusOK, out)
}
