// Package order handles publishing order events to Kafka.
package order

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	// TopicOrderCreated is the Kafka topic for new orders.
	TopicOrderCreated = "order.created"

	// SchemaVersion is the event schema version — bump on breaking changes.
	SchemaVersion = "1"
)

// OrderCreatedEvent is the payload published to Kafka when a reservation is confirmed and paid.
// Partitioned by UserID so all events for a user land on the same partition (ordering guarantee).
type OrderCreatedEvent struct {
	EventID        string    `json:"event_id"`
	ReservationID  string    `json:"reservation_id"`
	UserID         string    `json:"user_id"`
	ItemID         string    `json:"item_id"`
	DropID         string    `json:"drop_id"`
	IdempotencyKey string    `json:"idempotency_key"`
	PSPChargeID    string    `json:"psp_charge_id"`
	AmountCents    int64     `json:"amount_cents"`
	Currency       string    `json:"currency"`
	CreatedAt      time.Time `json:"created_at"`
	SchemaVersion  string    `json:"schema_version"`
}

// Publisher writes order events to Kafka.
type Publisher struct {
	writer *kafka.Writer
}

// NewPublisher creates a Publisher connected to the given Kafka brokers.
func NewPublisher(brokers []string) *Publisher {
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        TopicOrderCreated,
		Balancer:     &kafka.Hash{}, // routes by message key (UserID) for consistent partitioning
		RequiredAcks: kafka.RequireAll,
		Async:        false,
		// Compression reduces network bandwidth during spike events.
		Compression: kafka.Snappy,
		// Batch settings — tune based on observed throughput vs. latency requirements.
		BatchSize:    100,
		BatchTimeout: 5 * time.Millisecond,
	}
	return &Publisher{writer: w}
}

// Publish serialises and publishes an OrderCreatedEvent to Kafka.
// The message key is the UserID, ensuring all events for a user land on the same partition.
// This call blocks until the message is acknowledged by all ISR replicas (RequireAll).
func (p *Publisher) Publish(ctx context.Context, event OrderCreatedEvent) error {
	event.SchemaVersion = SchemaVersion
	if event.CreatedAt.IsZero() {
		event.CreatedAt = time.Now().UTC()
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal order event: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(event.UserID), // partition key
		Value: payload,
		Headers: []kafka.Header{
			{Key: "event_type", Value: []byte("order.created")},
			{Key: "schema_version", Value: []byte(SchemaVersion)},
			{Key: "idempotency_key", Value: []byte(event.IdempotencyKey)},
		},
	}

	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("write order event to kafka: %w", err)
	}
	return nil
}

// Close shuts down the Kafka writer, flushing any buffered messages.
func (p *Publisher) Close() error {
	return p.writer.Close()
}
