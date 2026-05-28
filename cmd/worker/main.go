// Command worker consumes order.created events, auto-creates a follow-up case,
// runs the existing work-order pipeline, and (in a separate goroutine) ticks
// every N seconds to escalate cases past their SLA.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/omnifiber/order-intake-backend/internal/cases"
	"github.com/omnifiber/order-intake-backend/internal/config"
	"github.com/omnifiber/order-intake-backend/internal/domain"
	"github.com/omnifiber/order-intake-backend/internal/events"
	"github.com/omnifiber/order-intake-backend/internal/notify"
	"github.com/omnifiber/order-intake-backend/internal/store"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg, err := config.Load()
	if err != nil {
		logger.Error("config load failed", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("database connect failed", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	pub := events.NewPublisher(cfg.KafkaBrokers)
	defer pub.Close()

	notifier := &notify.LogNotifier{Logger: logger}

	// SLA ticker runs alongside the Kafka consumer.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		runSLATicker(ctx, st, pub, notifier, logger, time.Duration(cfg.SLAScanIntervalSecs)*time.Second)
	}()

	reader := events.NewReader(cfg.KafkaBrokers, "order-worker", events.TopicOrderCreated)
	defer reader.Close()

	logger.Info("worker started; waiting for order.created events",
		"sla_seconds", cfg.SLASeconds, "scan_interval_seconds", cfg.SLAScanIntervalSecs)

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				logger.Info("worker shutting down")
				break
			}
			logger.Error("read message failed", "err", err)
			continue
		}

		var evt events.OrderCreated
		if err := json.Unmarshal(msg.Value, &evt); err != nil {
			logger.Error("bad event payload", "err", err)
			continue
		}

		if err := handleOrderCreated(ctx, st, pub, logger, evt, cfg.SLASeconds); err != nil {
			logger.Error("handling order.created failed", "err", err, "order_id", evt.OrderID)
		}
	}
	wg.Wait()
	logger.Info("worker shutdown complete")
}

// handleOrderCreated does three things, in order:
//  1) creates a follow-up case (OPEN, sla_due_at = now + slaSeconds)
//  2) creates a work order (mock Skedulo), 2 days out
//  3) marches the order PENDING -> SCHEDULED -> HANDED_OFF
//
// The case is INDEPENDENT of order status — closing the order does not close
// the case. The case represents the agent's follow-up obligation.
func handleOrderCreated(ctx context.Context, st *store.Store, pub *events.Publisher, logger *slog.Logger, evt events.OrderCreated, slaSeconds int) error {
	logger.Info("processing order.created", "order_id", evt.OrderID, "customer_id", evt.CustomerID)

	// Idempotency: Kafka delivery is at-least-once, so a worker restart or
	// consumer rebalance can redeliver this event. If we already created a case
	// for this order, the whole handler ran before — skip to avoid duplicate
	// cases and work orders.
	if existing, err := st.ListCases(ctx, "", "", evt.OrderID); err != nil {
		return fmt.Errorf("check existing case: %w", err)
	} else if len(existing) > 0 {
		logger.Info("case already exists for order; skipping redelivered event",
			"order_id", evt.OrderID, "case_id", existing[0].ID)
		return nil
	}

	// 1) Create the follow-up case.
	caseID := fmt.Sprintf("CASE-%06d", rand.Intn(900000)+100000)
	queueID := cases.RouteByMarket(ctx, st, "") // Phase 1 -> "default"
	slaDue := time.Now().Add(time.Duration(slaSeconds) * time.Second)
	newCase := domain.Case{
		ID:         caseID,
		CaseType:   domain.CaseTypeOrderFollowUp,
		OrderID:    evt.OrderID,
		CustomerID: evt.CustomerID,
		QueueID:    queueID,
		Status:     domain.CaseStatusOpen,
		Priority:   domain.PriorityNormal,
		Subject:    fmt.Sprintf("Follow up on order %s", evt.OrderID),
		SLADueAt:   slaDue,
	}
	if err := st.CreateCase(ctx, newCase); err != nil {
		return fmt.Errorf("create case: %w", err)
	}
	if err := pub.Publish(ctx, events.TopicCaseCreated, evt.CustomerID, events.CaseCreated{
		CaseID: caseID, CaseType: domain.CaseTypeOrderFollowUp,
		OrderID: evt.OrderID, CustomerID: evt.CustomerID, QueueID: queueID, SLADueAt: slaDue,
	}); err != nil {
		return fmt.Errorf("publish case.created: %w", err)
	}
	logger.Info("case created", "case_id", caseID, "order_id", evt.OrderID,
		"queue_id", queueID, "sla_due_at", slaDue)

	// 2) Create a work order in our mock Skedulo store, scheduled two days out.
	scheduledAt := time.Now().AddDate(0, 0, 2)
	workOrderID := fmt.Sprintf("WO-%06d", rand.Intn(900000)+100000)
	wo := domain.WorkOrder{
		ID:            workOrderID,
		OrderID:       evt.OrderID,
		JobType:       evt.JobType,
		SkeduloStatus: "SCHEDULED",
		ScheduledAt:   &scheduledAt,
	}
	if err := st.CreateWorkOrder(ctx, wo); err != nil {
		return err
	}

	// 3) Advance the order through its lifecycle.
	if err := st.UpdateOrderStatus(ctx, evt.OrderID, domain.StatusScheduled); err != nil {
		return err
	}
	if err := pub.Publish(ctx, events.TopicOrderScheduled, evt.CustomerID, events.OrderScheduled{
		OrderID: evt.OrderID, SlotID: "SLOT-0-AM", ScheduledAt: scheduledAt,
	}); err != nil {
		return err
	}
	if err := st.UpdateOrderStatus(ctx, evt.OrderID, domain.StatusHandedOff); err != nil {
		return err
	}
	if err := pub.Publish(ctx, events.TopicOrderHandedOff, evt.CustomerID, events.OrderHandedOff{
		OrderID: evt.OrderID, WorkOrderID: workOrderID,
	}); err != nil {
		return err
	}

	logger.Info("order handed off", "order_id", evt.OrderID, "work_order_id", workOrderID)
	return nil
}

// runSLATicker is the background loop that escalates cases past their deadline.
func runSLATicker(ctx context.Context, st *store.Store, pub *events.Publisher, notifier notify.Notifier, logger *slog.Logger, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	logger.Info("SLA ticker started", "interval", interval)

	for {
		select {
		case <-ctx.Done():
			logger.Info("SLA ticker stopping")
			return
		case <-ticker.C:
			tickSLA(ctx, st, pub, notifier, logger)
		}
	}
}

// tickSLA pulls every case that has breached SLA and is not yet escalated,
// then processes each one.
func tickSLA(ctx context.Context, st *store.Store, pub *events.Publisher, notifier notify.Notifier, logger *slog.Logger) {
	list, err := st.ListEscalatableCases(ctx)
	if err != nil {
		logger.Error("ListEscalatableCases failed", "err", err)
		return
	}
	if len(list) == 0 {
		return
	}
	logger.Info("SLA ticker: cases past SLA", "count", len(list))
	for _, c := range list {
		if err := escalateCase(ctx, st, pub, notifier, logger, c); err != nil {
			logger.Error("escalate case failed", "case_id", c.ID, "err", err)
		}
	}
}

// escalateCase sends BOTH SMS and email (when the customer has them), records
// EACH attempt in `communications`, marks the case escalated, and publishes
// case.sla_breached. The case status itself does not change — escalation is a
// side effect, not a state transition.
func escalateCase(ctx context.Context, st *store.Store, pub *events.Publisher, notifier notify.Notifier, logger *slog.Logger, c domain.Case) error {
	cust, err := st.GetCustomer(ctx, c.CustomerID)
	if err != nil {
		return fmt.Errorf("get customer %s: %w", c.CustomerID, err)
	}

	subject := fmt.Sprintf("Action needed on order %s", c.OrderID)
	body := fmt.Sprintf("Hi %s, our team hasn't completed case %s for order %s within the agreed window. Please reply or call us.",
		cust.Name, c.ID, c.OrderID)

	var channels []string
	var firstRecipient string

	if cust.Phone != "" {
		firstRecipient = cust.Phone
		msgID, sendErr := notifier.SendSMS(ctx, cust.Phone, body)
		status := "SENT"
		if sendErr != nil {
			status = "FAILED"
		}
		_ = st.CreateCommunication(ctx, domain.Communication{
			ID: uuid.NewString(), CaseID: c.ID, OrderID: c.OrderID,
			Channel: "SMS", Direction: "OUTBOUND", Recipient: cust.Phone,
			Body: body, Status: status, ProviderMessageID: msgID,
		})
		if sendErr == nil {
			channels = append(channels, "SMS")
		}
	}
	if cust.Email != "" {
		if firstRecipient == "" {
			firstRecipient = cust.Email
		}
		msgID, sendErr := notifier.SendEmail(ctx, cust.Email, subject, body)
		status := "SENT"
		if sendErr != nil {
			status = "FAILED"
		}
		_ = st.CreateCommunication(ctx, domain.Communication{
			ID: uuid.NewString(), CaseID: c.ID, OrderID: c.OrderID,
			Channel: "EMAIL", Direction: "OUTBOUND", Recipient: cust.Email,
			Subject: subject, Body: body, Status: status, ProviderMessageID: msgID,
		})
		if sendErr == nil {
			channels = append(channels, "EMAIL")
		}
	}

	if len(channels) == 0 {
		// No contact info — record a FAILED stub so we don't loop on this case.
		_ = st.CreateCommunication(ctx, domain.Communication{
			ID: uuid.NewString(), CaseID: c.ID, OrderID: c.OrderID,
			Channel: "NONE", Direction: "OUTBOUND", Recipient: "(no contact)",
			Subject: subject, Body: body, Status: "FAILED",
		})
	}

	if err := st.SetCaseEscalated(ctx, c.ID, time.Now()); err != nil {
		return fmt.Errorf("set escalated_at: %w", err)
	}

	channelStr := "NONE"
	if len(channels) > 0 {
		channelStr = strings.Join(channels, "+")
	}
	_ = pub.Publish(ctx, events.TopicCaseSLABreached, c.CustomerID, events.CaseSLABreached{
		CaseID: c.ID, OrderID: c.OrderID, CustomerID: c.CustomerID,
		Channel: channelStr, Recipient: firstRecipient,
	})
	logger.Info("case SLA breached and escalated",
		"case_id", c.ID, "order_id", c.OrderID, "channels", channelStr)
	return nil
}
