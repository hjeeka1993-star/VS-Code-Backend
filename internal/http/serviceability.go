package http

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/omnifiber/order-intake-backend/internal/store"
)

type serviceabilityRequest struct {
	Address string `json:"address"`
}

type serviceabilityResponse struct {
	Serviceable bool   `json:"serviceable"`
	Market      string `json:"market"`
	AddressType string `json:"addressType"`
	ROE         string `json:"roe"`
}

// checkServiceability answers "can we install service at this address?".
func (a *API) checkServiceability(w http.ResponseWriter, r *http.Request) {
	var req serviceabilityRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Address == "" {
		writeError(w, http.StatusBadRequest, "address is required")
		return
	}

	addr, err := a.store.FindAddressByLine(r.Context(), req.Address)
	if errors.Is(err, store.ErrNotFound) {
		// Unknown address: report "not serviceable" rather than an error.
		writeJSON(w, http.StatusOK, serviceabilityResponse{Serviceable: false})
		return
	}
	if err != nil {
		a.log.Error("serviceability lookup failed", "err", err)
		writeError(w, http.StatusInternalServerError, "lookup failed")
		return
	}

	writeJSON(w, http.StatusOK, serviceabilityResponse{
		Serviceable: addr.Serviceable,
		Market:      addr.Market,
		AddressType: addr.AddressType,
		ROE:         addr.ROE,
	})
}
