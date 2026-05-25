// Package payment defines the message schema that flows through Kafka.
// Keeping it in a dedicated package means producer and consumer share
// the exact same type — if you change a field, both sides update together.
package payment

import (
	"encoding/json"
	"fmt"
	"time"
)

// Event is one payment moving through the pipeline.
// PaymentID is the natural idempotency key: the same PaymentID seen
// twice MUST be treated as a duplicate by the consumer.
type Event struct {
	PaymentID string    `json:"payment_id"`
	UserID    string    `json:"user_id"`
	Amount    int64     `json:"amount_cents"`
	Currency  string    `json:"currency"`
	CreatedAt time.Time `json:"created_at"`
}

func (e Event) Marshal() ([]byte, error) {
	return json.Marshal(e)
}

func Unmarshal(b []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(b, &e); err != nil {
		return Event{}, fmt.Errorf("decode payment: %w", err)
	}
	return e, nil
}
