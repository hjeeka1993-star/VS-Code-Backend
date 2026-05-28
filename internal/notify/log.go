package notify

import (
	"context"
	"log/slog"

	"github.com/google/uuid"
)

// LogNotifier "sends" messages by logging them. Useful for local dev and tests.
// It always returns success (no provider can fail). Every call generates a fake
// provider_message_id so the recorded communications row looks realistic.
type LogNotifier struct {
	Logger *slog.Logger
}

func (n *LogNotifier) SendEmail(ctx context.Context, to, subject, body string) (string, error) {
	id := "msg-" + uuid.NewString()
	n.Logger.Info("notify EMAIL (logged, no provider)",
		"to", to, "subject", subject, "body_preview", preview(body), "message_id", id)
	return id, nil
}

func (n *LogNotifier) SendSMS(ctx context.Context, to, body string) (string, error) {
	id := "msg-" + uuid.NewString()
	n.Logger.Info("notify SMS (logged, no provider)",
		"to", to, "body_preview", preview(body), "message_id", id)
	return id, nil
}

func preview(s string) string {
	const n = 80
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
