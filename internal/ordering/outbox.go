package ordering

import (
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
