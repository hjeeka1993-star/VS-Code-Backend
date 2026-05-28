package http

import "net/http"

// health is a simple liveness check: always 200 with {"status":"ok"}.
func (a *API) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
