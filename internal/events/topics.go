// Package events is the Kafka plumbing: topic names, the producer, and a helper
// to build consumers. Event payloads are JSON for now (no schema registry yet).
package events

import "time"

// Topic names. Keys on every message are the customerId so that all events for
// one customer land on the same partition and stay in order.
const (
	TopicOrderCreated   = "order.created"
	TopicOrderScheduled = "order.scheduled"
	TopicOrderHandedOff = "order.handed_off"

	// Case-management topics (added in 0002).
	TopicCaseCreated     = "case.created"
	TopicCaseSLABreached = "case.sla_breached"
	TopicCaseClosed      = "case.closed"
)

// OrderCreated is published by the API after an order row is committed.
type OrderCreated struct {
	OrderID    string `json:"orderId"`
	CustomerID string `json:"customerId"`
	PlanID     string `json:"planId"`
	AgentID    string `json:"agentId"`
	JobType    string `json:"jobType"`
}

// OrderScheduled is published by the worker once it picks an install slot.
type OrderScheduled struct {
	OrderID     string    `json:"orderId"`
	SlotID      string    `json:"slotId"`
	ScheduledAt time.Time `json:"scheduledAt"`
}

// OrderHandedOff is published by the worker once the work order is created.
type OrderHandedOff struct {
	OrderID     string `json:"orderId"`
	WorkOrderID string `json:"workOrderId"`
}

// --- Case events ---

// CaseCreated is published by the worker right after auto-creating a case from
// a new order.
type CaseCreated struct {
	CaseID     string    `json:"caseId"`
	CaseType   string    `json:"caseType"`
	OrderID    string    `json:"orderId"`
	CustomerID string    `json:"customerId"`
	QueueID    string    `json:"queueId"`
	SLADueAt   time.Time `json:"slaDueAt"`
}

// CaseSLABreached is published by the SLA ticker after the escalation
// notifications have been sent and recorded.
type CaseSLABreached struct {
	CaseID     string `json:"caseId"`
	OrderID    string `json:"orderId"`
	CustomerID string `json:"customerId"`
	Channel    string `json:"channel"`   // "SMS", "EMAIL", or "SMS+EMAIL"
	Recipient  string `json:"recipient"` // primary recipient (phone if used, else email)
}

// CaseClosed is published when an agent closes a case via the API.
type CaseClosed struct {
	CaseID   string    `json:"caseId"`
	ClosedAt time.Time `json:"closedAt"`
}
