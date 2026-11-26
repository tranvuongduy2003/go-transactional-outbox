package inventory

import (
	"errors"
	"fmt"
	"time"

	"github.com/shopspring/decimal"
)

var (
	ErrNotFound          = errors.New("product not found")
	ErrInvalidInput      = errors.New("invalid input")
	ErrInsufficientStock = errors.New("insufficient stock")
	ErrConflict          = errors.New("concurrency conflict, please retry")
)

type Product struct {
	ID                int64           `json:"id"`
	SKU               string          `json:"sku"`
	Name              string          `json:"name"`
	Price             decimal.Decimal `json:"price"`
	AvailableQuantity int             `json:"available_quantity"`
	ReservedQuantity  int             `json:"reserved_quantity"`
	UpdatedAt         *time.Time      `json:"updated_at"`
	Version           uint32          `json:"-"` // PostgreSQL xmin optimistic lock
}

func (p *Product) Reserve(qty int) error {
	if qty <= 0 {
		return fmt.Errorf("%w: quantity must be greater than 0", ErrInvalidInput)
	}
	if qty > p.AvailableQuantity {
		return fmt.Errorf("%w: %s requested %d, available %d", ErrInsufficientStock, p.SKU, qty, p.AvailableQuantity)
	}
	p.AvailableQuantity -= qty
	p.ReservedQuantity += qty
	now := time.Now().UTC()
	p.UpdatedAt = &now
	return nil
}

// Release returns reserved stock back to available stock when an order is cancelled.
func (p *Product) Release(qty int) error {
	if qty <= 0 {
		return fmt.Errorf("%w: quantity must be greater than 0", ErrInvalidInput)
	}
	if qty > p.ReservedQuantity {
		return fmt.Errorf("%w: %s release %d, reserved %d", ErrInsufficientStock, p.SKU, qty, p.ReservedQuantity)
	}
	p.ReservedQuantity -= qty
	p.AvailableQuantity += qty
	now := time.Now().UTC()
	p.UpdatedAt = &now
	return nil
}
