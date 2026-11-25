package ordering

import (
	"context"
	"embed"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
	"github.com/system-design/go-transactional-outbox/internal/platform/db"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) Migrate(ctx context.Context) error {
	return db.Migrate(ctx, s.pool, "ordering", migrationsFS, "migrations")
}

func (s *Store) List(ctx context.Context) ([]Order, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, customer_name, product_id, quantity, unit_price::text, total_amount::text, status, created_at
		FROM ordering.orders
		ORDER BY created_at DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("list orders: %w", err)
	}
	defer rows.Close()

	orders := make([]Order, 0)
	for rows.Next() {
		var o Order
		var unitPriceStr, totalStr string
		if err := rows.Scan(&o.ID, &o.CustomerName, &o.ProductID, &o.Quantity, &unitPriceStr, &totalStr, &o.Status, &o.CreatedAt); err != nil {
			return nil, err
		}
		if o.UnitPrice, err = decimal.NewFromString(unitPriceStr); err != nil {
			return nil, err
		}
		if o.TotalAmount, err = decimal.NewFromString(totalStr); err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}
	return orders, rows.Err()
}

func (s *Store) Create(ctx context.Context, o *Order) error {
	err := s.pool.QueryRow(ctx, `
		INSERT INTO ordering.orders (customer_name, product_id, quantity, unit_price, total_amount, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id
	`, o.CustomerName, o.ProductID, o.Quantity, o.UnitPrice.StringFixed(2), o.TotalAmount.StringFixed(2), o.Status, o.CreatedAt).Scan(&o.ID)
	if err != nil {
		return fmt.Errorf("insert order: %w", err)
	}
	return nil
}
