package ordering

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/shopspring/decimal"
)

var ErrInvalidInput = errors.New("invalid input")

type Order struct {
	ID           int64           `json:"id"`
	CustomerName string          `json:"customer_name"`
	ProductID    int64           `json:"product_id"`
	Quantity     int             `json:"quantity"`
	UnitPrice    decimal.Decimal `json:"unit_price"`
	TotalAmount  decimal.Decimal `json:"total_amount"`
	Status       string          `json:"status"`
	CreatedAt    time.Time       `json:"created_at"`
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
	return &Order{
		CustomerName: name,
		ProductID:    productID,
		Quantity:     quantity,
		UnitPrice:    price,
		TotalAmount:  price.Mul(decimal.NewFromInt(int64(quantity))).Round(2),
		Status:       "Pending",
		CreatedAt:    time.Now().UTC(),
	}, nil
}
