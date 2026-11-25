package ordering

import (
	"time"

	"github.com/google/uuid"
)

type OutboxMessage struct {
	ID          uuid.UUID  `json:"id"`
	Type        string     `json:"type"`
	Payload     []byte     `json:"payload"`
	OccurredAt  time.Time  `json:"occurred_at"`
	ProcessedAt *time.Time `json:"processed_at,omitempty"`
}

type OrderPlacedEvent struct {
	OrderID   int64     `json:"order_id"`
	ProductID int64     `json:"product_id"`
	Quantity  int       `json:"quantity"`
	PlacedAt  time.Time `json:"placed_at"`
}
