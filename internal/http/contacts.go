package http

import (
	"encoding/json"
	"net/http"

	"github.com/google/uuid"

	"github.com/omnifiber/order-intake-backend/internal/domain"
)

type contactRequest struct {
	Name        string `json:"name"`
	Email       string `json:"email"`
	Phone       string `json:"phone"`
	Preferences string `json:"preferences"` // accepted but not persisted in this schema
	Marketing   bool   `json:"marketing"`   // accepted but not persisted in this schema
}

type contactResponse struct {
	CustomerID string `json:"customerId"`
}

// saveContact creates a customer record and returns its new id, which the
// frontend then passes when creating the order.
func (a *API) saveContact(w http.ResponseWriter, r *http.Request) {
	var req contactRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if req.Phone == "" && req.Email == "" {
		writeError(w, http.StatusBadRequest, "phone or email is required")
		return
	}

	c := domain.Customer{
		ID:    uuid.NewString(), // generate a fresh unique id
		Name:  req.Name,
		Email: req.Email,
		Phone: req.Phone,
	}
	if err := a.store.CreateCustomer(r.Context(), c); err != nil {
		a.log.Error("save contact failed", "err", err)
		writeError(w, http.StatusInternalServerError, "could not save contact")
		return
	}
	a.log.Info("contact saved", "customer_id", c.ID)
	writeJSON(w, http.StatusCreated, contactResponse{CustomerID: c.ID})
}
