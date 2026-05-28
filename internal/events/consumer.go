package events

import "github.com/segmentio/kafka-go"

// NewReader builds a Kafka consumer for one topic within a consumer group.
// Using a GroupID lets Kafka remember which messages this consumer has handled,
// so restarting the worker resumes where it left off.
func NewReader(brokers []string, groupID, topic string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  groupID,
		Topic:    topic,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
}
