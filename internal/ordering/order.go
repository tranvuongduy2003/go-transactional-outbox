package ordering

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/shopspring/decimal"
)

var (
	ErrInvalidInput          = errors.New("invalid input")
	ErrNotFound              = errors.New("order not found")
	ErrOrderAlreadyCancelled = errors.New("order already cancelled")
)

// DomainEvent represents a state change recorded by an Order aggregate.
type DomainEvent interface {
	EventType() string
}

type OrderPlaced struct {
	PlacedAt time.Time
}

func (OrderPlaced) EventType() string { return "order.placed" }

type OrderCancelled struct {
	CancelledAt time.Time
}

func (OrderCancelled) EventType() string { return "order.cancelled" }

type Order struct {
	ID           int64           `json:"id"`
	CustomerName string          `json:"customer_name"`
	ProductID    int64           `json:"product_id"`
	Quantity     int             `json:"quantity"`
	UnitPrice    decimal.Decimal `json:"unit_price"`
	TotalAmount  decimal.Decimal `json:"total_amount"`
	Status       string          `json:"status"`
	Version      int64           `json:"version"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    *time.Time      `json:"updated_at,omitempty"`
	events       []DomainEvent
}

func (o *Order) record(e DomainEvent) {
	o.events = append(o.events, e)
}

// PullEvents returns and clears all uncommitted domain events recorded on the order.
func (o *Order) PullEvents() []DomainEvent {
	evts := o.events
	o.events = nil
	return evts
}

func NewOrder(customerName string, productID int64, quantity int, unitPrice decimal.Decimal) (*Order, error) {
	name := strings.TrimSpace(customerName)
	if name == "" {
		return nil, fmt.Errorf("%w: customer_name is required", ErrInvalidInput)
	}
	if productID <= 0 {
		return nil, fmt.Errorf("%w: product_id must be greater than 0", ErrInvalidInput)
	}
	if quantity <= 0 {
		return nil, fmt.Errorf("%w: quantity must be greater than 0", ErrInvalidInput)
	}
	if !unitPrice.IsPositive() {
		return nil, fmt.Errorf("%w: unit_price must be greater than 0", ErrInvalidInput)
	}

	price := unitPrice.Round(2)
	o := &Order{
		CustomerName: name,
		ProductID:    productID,
		Quantity:     quantity,
		UnitPrice:    price,
		TotalAmount:  price.Mul(decimal.NewFromInt(int64(quantity))).Round(2),
		Status:       "Pending",
		Version:      1,
		CreatedAt:    time.Now().UTC(),
	}
	o.record(OrderPlaced{PlacedAt: o.CreatedAt})
	return o, nil
}

// Cancel transitions the order to Cancelled and increments its aggregate version.
func (o *Order) Cancel() error {
	if o.Status == "Cancelled" {
		return ErrOrderAlreadyCancelled
	}
	now := time.Now().UTC()
	o.Status = "Cancelled"
	o.Version++
	o.UpdatedAt = &now
	o.record(OrderCancelled{CancelledAt: now})
	return nil
}
