package http

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type slotsRequest struct {
	JobType  string `json:"jobType"`
	Earliest string `json:"earliest"`
	Latest   string `json:"latest"`
	Region   string `json:"region"`
}

type slot struct {
	SlotID string    `json:"slotId"`
	Start  time.Time `json:"start"`
	End    time.Time `json:"end"`
	Region string    `json:"region"`
}

// searchSlots returns a few mock install windows. There is no slots table; in a
// real system this would call a scheduling service (Skedulo). We offer a morning
// and afternoon window for each of the next two days.
func (a *API) searchSlots(w http.ResponseWriter, r *http.Request) {
	var req slotsRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}

	day := time.Now().AddDate(0, 0, 1) // start from tomorrow
	base := time.Date(day.Year(), day.Month(), day.Day(), 9, 0, 0, 0, time.Local)

	slots := make([]slot, 0, 4)
	for i := 0; i < 2; i++ {
		morning := base.AddDate(0, 0, i)
		afternoon := morning.Add(4 * time.Hour)
		slots = append(slots,
			slot{SlotID: fmt.Sprintf("SLOT-%d-AM", i), Start: morning, End: morning.Add(2 * time.Hour), Region: req.Region},
			slot{SlotID: fmt.Sprintf("SLOT-%d-PM", i), Start: afternoon, End: afternoon.Add(2 * time.Hour), Region: req.Region},
		)
	}
	writeJSON(w, http.StatusOK, slots)
}
