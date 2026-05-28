package domain

import "time"

// CaseStatus is the lifecycle state of a case.
type CaseStatus string

const (
	CaseStatusOpen       CaseStatus = "OPEN"
	CaseStatusInProgress CaseStatus = "IN_PROGRESS"
	CaseStatusClosed     CaseStatus = "CLOSED"
	CaseStatusCancelled  CaseStatus = "CANCELLED"
)

// CasePriority is how urgent a case is.
type CasePriority string

const (
	PriorityLow    CasePriority = "LOW"
	PriorityNormal CasePriority = "NORMAL"
	PriorityHigh   CasePriority = "HIGH"
)

// CaseType values. Start with just OrderFollowUp; more can be added later.
const (
	CaseTypeOrderFollowUp = "OrderFollowUp"
)

// Case is an internal task to follow up on an order.
type Case struct {
	ID          string
	CaseType    string
	OrderID     string // may be empty for non-order cases (future)
	CustomerID  string
	QueueID     string
	Status      CaseStatus
	Priority    CasePriority
	Subject     string
	Description string
	CreatedAt   time.Time
	UpdatedAt   time.Time
	SLADueAt    time.Time
	EscalatedAt *time.Time
	ClosedAt    *time.Time
}

// Queue is a bucket of cases owned by a team / region.
type Queue struct {
	ID     string
	Name   string
	Market string // optional routing key
}

// Communication is one message we sent (or tried to send) to a customer.
type Communication struct {
	ID                string
	CaseID            string
	OrderID           string
	Channel           string // EMAIL | SMS
	Direction         string // OUTBOUND
	Recipient         string
	Subject           string
	Body              string
	Status            string // SENT | FAILED | QUEUED
	ProviderMessageID string
	CreatedAt         time.Time
}

// allowedCaseTransitions is the case state machine.
var allowedCaseTransitions = map[CaseStatus][]CaseStatus{
	CaseStatusOpen:       {CaseStatusInProgress, CaseStatusClosed, CaseStatusCancelled},
	CaseStatusInProgress: {CaseStatusClosed, CaseStatusCancelled, CaseStatusOpen},
	CaseStatusClosed:     {},
	CaseStatusCancelled:  {},
}

// CanTransitionTo reports whether moving from s to next is allowed.
func (s CaseStatus) CanTransitionTo(next CaseStatus) bool {
	for _, a := range allowedCaseTransitions[s] {
		if a == next {
			return true
		}
	}
	return false
}
