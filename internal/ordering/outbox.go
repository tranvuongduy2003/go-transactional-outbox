package ordering

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type OutboxMessage struct {
	ID            uuid.UUID  `json:"id"`
	Type          string     `json:"type"`
	Payload       []byte     `json:"payload"`
	OccurredAt    time.Time  `json:"occurred_at"`
	ProcessedAt   *time.Time `json:"processed_at,omitempty"`
	AttemptCount  int        `json:"attempt_count"`
	LastError     *string    `json:"last_error,omitempty"`
	NextAttemptAt *time.Time `json:"next_attempt_at,omitempty"`
	FailedAt      *time.Time `json:"failed_at,omitempty"`
	TraceParent   *string    `json:"trace_parent,omitempty"`
}

type OrderPlacedEvent struct {
	OrderID          int64     `json:"order_id"`
	ProductID        int64     `json:"product_id"`
	Quantity         int       `json:"quantity"`
	AggregateVersion int64     `json:"aggregate_version"`
	PlacedAt         time.Time `json:"placed_at"`
}

type OrderCancelledEvent struct {
	OrderID          int64     `json:"order_id"`
	ProductID        int64     `json:"product_id"`
	Quantity         int       `json:"quantity"`
	AggregateVersion int64     `json:"aggregate_version"`
	CancelledAt      time.Time `json:"cancelled_at"`
}

// mapToIntegrationEvent translates an internal domain event into an outbox integration event payload.
func mapToIntegrationEvent(o *Order, evt DomainEvent) (msgType string, payload []byte, ok bool, err error) {
	switch e := evt.(type) {
	case OrderPlaced:
		body, err := json.Marshal(OrderPlacedEvent{
			OrderID:          o.ID,
			ProductID:        o.ProductID,
			Quantity:         o.Quantity,
			AggregateVersion: o.Version,
			PlacedAt:         e.PlacedAt,
		})
		return e.EventType(), body, true, err
	case OrderCancelled:
		body, err := json.Marshal(OrderCancelledEvent{
			OrderID:          o.ID,
			ProductID:        o.ProductID,
			Quantity:         o.Quantity,
			AggregateVersion: o.Version,
			CancelledAt:      e.CancelledAt,
		})
		return e.EventType(), body, true, err
	default:
		return "", nil, false, nil
	}
}
