// Package domain holds the core business types and rules. It deliberately
// imports nothing from store, http, or events — the business logic must not
// depend on the database or the web framework. (This is the layering rule from
// AGENTS.md.)
package domain

import "time"

// OrderStatus is the lifecycle state of an order.
type OrderStatus string

const (
	StatusPending   OrderStatus = "PENDING"
	StatusValidated OrderStatus = "VALIDATED"
	StatusScheduled OrderStatus = "SCHEDULED"
	StatusHandedOff OrderStatus = "HANDED_OFF"
)

// Customer is the person placing the order.
type Customer struct {
	ID    string
	Name  string
	Email string
	Phone string
}

// Address is a location that may or may not be serviceable.
type Address struct {
	ID          string
	Line        string
	Market      string
	Serviceable bool
	AddressType string
	ROE         string
}

// Plan is an internet package the customer can buy.
type Plan struct {
	PlanID     string
	Name       string
	PriceCents int
}

// Agent is the call-center agent / technician.
type Agent struct {
	AgentID string
	Name    string
}

// Order is the central record this whole backend exists to create.
type Order struct {
	ID          string
	CustomerID  string
	AddressID   string
	PlanID      string
	AgentID     string
	Status      OrderStatus
	Fulfillment map[string]any // slot, region, special instructions
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// WorkOrder is the scheduling/install job created from an order by the worker.
type WorkOrder struct {
	ID            string
	OrderID       string
	JobType       string
	SkeduloStatus string
	ScheduledAt   *time.Time
	CreatedAt     time.Time
}
