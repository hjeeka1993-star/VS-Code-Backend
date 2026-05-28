package events

import (
	"context"
	"encoding/json"

	"github.com/segmentio/kafka-go"
)

// Publisher writes JSON messages to Kafka topics.
type Publisher struct {
	w *kafka.Writer
}

// NewPublisher creates a Publisher connected to the given brokers.
func NewPublisher(brokers []string) *Publisher {
	return &Publisher{
		w: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Balancer:               &kafka.Hash{}, // route by key -> stable partition per customer
			AllowAutoTopicCreation: true,          // create the topic on first use (dev convenience)
		},
	}
}

// Publish marshals payload to JSON and writes it to topic, keyed by key.
func (p *Publisher) Publish(ctx context.Context, topic, key string, payload any) error {
	value, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return p.w.WriteMessages(ctx, kafka.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: value,
	})
}

// Close flushes and closes the underlying writer.
func (p *Publisher) Close() error { return p.w.Close() }
