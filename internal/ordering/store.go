package ordering

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
	"github.com/system-design/go-transactional-outbox/internal/platform/db"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

type Store struct {
	pool     *pgxpool.Pool
	onOutbox func()
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// SetOutboxNotifier registers a callback invoked after an outbox transaction commits.
func (s *Store) SetOutboxNotifier(fn func()) {
	s.onOutbox = fn
}

func (s *Store) Migrate(ctx context.Context) error {
	return db.Migrate(ctx, s.pool, "ordering", migrationsFS, "migrations")
}

func (s *Store) List(ctx context.Context) ([]Order, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, customer_name, product_id, quantity, unit_price::text, total_amount::text, status, version, created_at, updated_at
		FROM ordering.orders
		ORDER BY created_at DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("list orders: %w", err)
	}
	defer rows.Close()

	orders := make([]Order, 0)
	for rows.Next() {
		o, err := scanOrder(rows)
		if err != nil {
			return nil, err
		}
		orders = append(orders, *o)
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
		INSERT INTO ordering.orders (customer_name, product_id, quantity, unit_price, total_amount, status, version, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id
	`, o.CustomerName, o.ProductID, o.Quantity, o.UnitPrice.StringFixed(2), o.TotalAmount.StringFixed(2), o.Status, o.Version, o.CreatedAt).Scan(&o.ID)
	if err != nil {
		return fmt.Errorf("insert order: %w", err)
	}

	if err := insertOutboxEvent(ctx, tx, "order.placed", OrderPlacedEvent{
		OrderID:          o.ID,
		ProductID:        o.ProductID,
		Quantity:         o.Quantity,
		AggregateVersion: o.Version,
		PlacedAt:         o.CreatedAt,
	}); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}
	s.notifyOutbox()
	return nil
}

// Cancel transitions an order to Cancelled and writes an order.cancelled outbox event atomically.
func (s *Store) Cancel(ctx context.Context, orderID int64) (*Order, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	o, err := scanOrder(tx.QueryRow(ctx, `
		SELECT id, customer_name, product_id, quantity, unit_price::text, total_amount::text, status, version, created_at, updated_at
		FROM ordering.orders
		WHERE id = $1
		FOR UPDATE
	`, orderID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get order %d: %w", orderID, err)
	}

	if err := o.Cancel(); err != nil {
		return nil, err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE ordering.orders
		SET status = $2, version = $3, updated_at = $4
		WHERE id = $1
	`, o.ID, o.Status, o.Version, o.UpdatedAt); err != nil {
		return nil, fmt.Errorf("update order %d: %w", o.ID, err)
	}

	if err := insertOutboxEvent(ctx, tx, "order.cancelled", OrderCancelledEvent{
		OrderID:          o.ID,
		ProductID:        o.ProductID,
		Quantity:         o.Quantity,
		AggregateVersion: o.Version,
		CancelledAt:      *o.UpdatedAt,
	}); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	s.notifyOutbox()
	return o, nil
}

func (s *Store) notifyOutbox() {
	if s.onOutbox != nil {
		s.onOutbox()
	}
}

func insertOutboxEvent(ctx context.Context, tx pgx.Tx, eventType string, evt any) error {
	msgID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("new outbox id: %w", err)
	}
	body, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", eventType, err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO ordering.outbox_messages (id, type, payload, occurred_at)
		VALUES ($1, $2, $3, $4)
	`, msgID, eventType, body, time.Now().UTC()); err != nil {
		return fmt.Errorf("insert outbox message: %w", err)
	}
	return nil
}

func scanOrder(row pgx.Row) (*Order, error) {
	var (
		o            Order
		unitPriceStr string
		totalStr     string
	)
	if err := row.Scan(
		&o.ID,
		&o.CustomerName,
		&o.ProductID,
		&o.Quantity,
		&unitPriceStr,
		&totalStr,
		&o.Status,
		&o.Version,
		&o.CreatedAt,
		&o.UpdatedAt,
	); err != nil {
		return nil, err
	}
	var err error
	if o.UnitPrice, err = decimal.NewFromString(unitPriceStr); err != nil {
		return nil, err
	}
	if o.TotalAmount, err = decimal.NewFromString(totalStr); err != nil {
		return nil, err
	}
	return &o, nil
}
