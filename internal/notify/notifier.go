// Package notify abstracts away "how do we actually send an email or SMS".
// The default implementation just logs — no third-party provider is contacted.
// Real providers (SendGrid, Twilio, ...) can plug in by implementing Notifier.
package notify

import "context"

// Notifier is the contract the worker uses to send messages.
type Notifier interface {
	SendEmail(ctx context.Context, to, subject, body string) (messageID string, err error)
	SendSMS(ctx context.Context, to, body string) (messageID string, err error)
}
