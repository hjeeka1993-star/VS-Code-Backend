package domain

import "fmt"

// allowedTransitions encodes the order state machine: from each status, which
// next statuses are legal. This is the single source of truth for the lifecycle
// PENDING -> VALIDATED -> SCHEDULED -> HANDED_OFF.
var allowedTransitions = map[OrderStatus][]OrderStatus{
	StatusPending:   {StatusValidated, StatusScheduled},
	StatusValidated: {StatusScheduled},
	StatusScheduled: {StatusHandedOff},
	StatusHandedOff: {},
}

// CanTransitionTo reports whether moving from s to next is allowed.
func (s OrderStatus) CanTransitionTo(next OrderStatus) bool {
	for _, allowed := range allowedTransitions[s] {
		if allowed == next {
			return true
		}
	}
	return false
}

// Transition returns next if the move is legal, otherwise an error. Keeping this
// in one place stops the rest of the code from setting nonsensical statuses.
func (s OrderStatus) Transition(next OrderStatus) (OrderStatus, error) {
	if !s.CanTransitionTo(next) {
		return s, fmt.Errorf("illegal order status transition: %s -> %s", s, next)
	}
	return next, nil
}
