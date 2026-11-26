package ordering

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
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
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	err = tx.QueryRow(ctx, `
		INSERT INTO ordering.orders (customer_name, product_id, quantity, unit_price, total_amount, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id
	`, o.CustomerName, o.ProductID, o.Quantity, o.UnitPrice.StringFixed(2), o.TotalAmount.StringFixed(2), o.Status, o.CreatedAt).Scan(&o.ID)
	if err != nil {
		return fmt.Errorf("insert order: %w", err)
	}

	msgID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("new outbox id: %w", err)
	}

	body, err := json.Marshal(OrderPlacedEvent{
		OrderID:   o.ID,
		ProductID: o.ProductID,
		Quantity:  o.Quantity,
		PlacedAt:  o.CreatedAt,
	})
	if err != nil {
		return fmt.Errorf("marshal order_placed: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO ordering.outbox_messages (id, type, payload, occurred_at)
		VALUES ($1, $2, $3, $4)
	`, msgID, "order.placed", body, time.Now().UTC()); err != nil {
		return fmt.Errorf("insert outbox message: %w", err)
	}

	return tx.Commit(ctx)
}
