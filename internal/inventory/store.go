package inventory

import (
	"context"
	"embed"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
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
	return db.Migrate(ctx, s.pool, "inventory", migrationsFS, "migrations")
}

func (s *Store) List(ctx context.Context) ([]Product, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, sku, name, price::text, available_quantity, reserved_quantity, updated_at, xmin::text::bigint
		FROM inventory.products
		ORDER BY id ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("list products: %w", err)
	}
	defer rows.Close()

	products := make([]Product, 0)
	for rows.Next() {
		p, err := scanProduct(rows)
		if err != nil {
			return nil, err
		}
		products = append(products, *p)
	}
	return products, rows.Err()
}

func (s *Store) Get(ctx context.Context, id int64) (*Product, error) {
	p, err := scanProduct(s.pool.QueryRow(ctx, `
		SELECT id, sku, name, price::text, available_quantity, reserved_quantity, updated_at, xmin::text::bigint
		FROM inventory.products
		WHERE id = $1
	`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get product %d: %w", id, err)
	}
	return p, nil
}

// Update persists stock changes with optimistic concurrency using PostgreSQL xmin.
func (s *Store) Update(ctx context.Context, p *Product) error {
	var newVersion int64
	err := s.pool.QueryRow(ctx, `
		UPDATE inventory.products
		SET available_quantity = $2, reserved_quantity = $3, updated_at = $4
		WHERE id = $1 AND xmin = $5::text::xid
		RETURNING xmin::text::bigint
	`, p.ID, p.AvailableQuantity, p.ReservedQuantity, p.UpdatedAt, fmt.Sprintf("%d", p.Version)).Scan(&newVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrConflict
	}
	if err != nil {
		return fmt.Errorf("update product %d: %w", p.ID, err)
	}
	p.Version = uint32(newVersion)
	return nil
}

type ReservationStatus string

const (
	ReservationStatusReserved  ReservationStatus = "Reserved"
	ReservationStatusCancelled ReservationStatus = "Cancelled"
)

type OrderReservation struct {
	OrderID          int64
	ProductID        int64
	Quantity         int
	Status           ReservationStatus
	AggregateVersion int64
}

type ProcessResult struct {
	AlreadyProcessed  bool
	IgnoredOutOfOrder bool
	Status            ReservationStatus
}

// applyOrderPlaced computes the next reservation state and stock delta for an order.placed event.
func applyOrderPlaced(current *OrderReservation, evt OrderPlacedEvent) (next *OrderReservation, reserveQty int, ignored bool) {
	if current != nil {
		// Ignore stale versions or orders already marked Cancelled (e.g. order.cancelled arrived first).
		if evt.AggregateVersion <= current.AggregateVersion || current.Status == ReservationStatusCancelled || current.Status == ReservationStatusReserved {
			return nil, 0, true
		}
	}
	return &OrderReservation{
		OrderID:          evt.OrderID,
		ProductID:        evt.ProductID,
		Quantity:         evt.Quantity,
		Status:           ReservationStatusReserved,
		AggregateVersion: evt.AggregateVersion,
	}, evt.Quantity, false
}

// applyOrderCancelled computes the next reservation state and stock release delta for an order.cancelled event.
func applyOrderCancelled(current *OrderReservation, evt OrderCancelledEvent) (next *OrderReservation, releaseQty int, ignored bool) {
	if current == nil {
		// order.cancelled arrived before order.placed: record Cancelled state without releasing stock.
		return &OrderReservation{
			OrderID:          evt.OrderID,
			ProductID:        evt.ProductID,
			Quantity:         evt.Quantity,
			Status:           ReservationStatusCancelled,
			AggregateVersion: evt.AggregateVersion,
		}, 0, false
	}
	if evt.AggregateVersion <= current.AggregateVersion || current.Status == ReservationStatusCancelled {
		return nil, 0, true
	}
	return &OrderReservation{
		OrderID:          current.OrderID,
		ProductID:        current.ProductID,
		Quantity:         current.Quantity,
		Status:           ReservationStatusCancelled,
		AggregateVersion: evt.AggregateVersion,
	}, current.Quantity, false
}

func (s *Store) HandleOrderPlaced(ctx context.Context, messageID uuid.UUID, consumer string, evt OrderPlacedEvent) (ProcessResult, error) {
	return s.processOrderEvent(ctx, messageID, consumer, evt.OrderID, func(current *OrderReservation) (*OrderReservation, int, bool, error) {
		next, qty, ignored := applyOrderPlaced(current, evt)
		return next, qty, ignored, nil
	}, func(p *Product, qty int) error {
		return p.Reserve(qty)
	})
}

func (s *Store) HandleOrderCancelled(ctx context.Context, messageID uuid.UUID, consumer string, evt OrderCancelledEvent) (ProcessResult, error) {
	return s.processOrderEvent(ctx, messageID, consumer, evt.OrderID, func(current *OrderReservation) (*OrderReservation, int, bool, error) {
		next, qty, ignored := applyOrderCancelled(current, evt)
		return next, qty, ignored, nil
	}, func(p *Product, qty int) error {
		return p.Release(qty)
	})
}

func (s *Store) processOrderEvent(
	ctx context.Context,
	messageID uuid.UUID,
	consumer string,
	orderID int64,
	transition func(current *OrderReservation) (next *OrderReservation, stockQty int, ignored bool, err error),
	mutateStock func(p *Product, qty int) error,
) (ProcessResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ProcessResult{}, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `
		INSERT INTO inventory.processed_messages (message_id, consumer, processed_at)
		VALUES ($1, $2, now())
		ON CONFLICT DO NOTHING
	`, messageID, consumer)
	if err != nil {
		return ProcessResult{}, fmt.Errorf("insert processed message: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ProcessResult{AlreadyProcessed: true}, nil
	}

	current, err := getOrderReservationForUpdate(ctx, tx, orderID)
	if err != nil {
		return ProcessResult{}, err
	}

	next, stockQty, ignored, err := transition(current)
	if err != nil {
		return ProcessResult{}, err
	}
	if ignored {
		if err := tx.Commit(ctx); err != nil {
			return ProcessResult{}, err
		}
		return ProcessResult{IgnoredOutOfOrder: true, Status: current.Status}, nil
	}

	if stockQty > 0 {
		p, err := scanProduct(tx.QueryRow(ctx, `
			SELECT id, sku, name, price::text, available_quantity, reserved_quantity, updated_at, xmin::text::bigint
			FROM inventory.products
			WHERE id = $1
		`, next.ProductID))
		if errors.Is(err, pgx.ErrNoRows) {
			return ProcessResult{}, ErrNotFound
		}
		if err != nil {
			return ProcessResult{}, fmt.Errorf("get product %d: %w", next.ProductID, err)
		}

		if err := mutateStock(p, stockQty); err != nil {
			return ProcessResult{}, err
		}

		var newVersion int64
		err = tx.QueryRow(ctx, `
			UPDATE inventory.products
			SET available_quantity = $2, reserved_quantity = $3, updated_at = $4
			WHERE id = $1 AND xmin = $5::text::xid
			RETURNING xmin::text::bigint
		`, p.ID, p.AvailableQuantity, p.ReservedQuantity, p.UpdatedAt, fmt.Sprintf("%d", p.Version)).Scan(&newVersion)
		if errors.Is(err, pgx.ErrNoRows) {
			return ProcessResult{}, ErrConflict
		}
		if err != nil {
			return ProcessResult{}, err
		}
	}

	if err := upsertOrderReservation(ctx, tx, next); err != nil {
		return ProcessResult{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return ProcessResult{}, err
	}
	return ProcessResult{Status: next.Status}, nil
}

func getOrderReservationForUpdate(ctx context.Context, tx pgx.Tx, orderID int64) (*OrderReservation, error) {
	var r OrderReservation
	var status string
	err := tx.QueryRow(ctx, `
		SELECT order_id, product_id, quantity, status, aggregate_version
		FROM inventory.order_reservations
		WHERE order_id = $1
		FOR UPDATE
	`, orderID).Scan(&r.OrderID, &r.ProductID, &r.Quantity, &status, &r.AggregateVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get order reservation %d: %w", orderID, err)
	}
	r.Status = ReservationStatus(status)
	return &r, nil
}

func upsertOrderReservation(ctx context.Context, tx pgx.Tx, r *OrderReservation) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO inventory.order_reservations (order_id, product_id, quantity, status, aggregate_version, updated_at)
		VALUES ($1, $2, $3, $4, $5, now())
		ON CONFLICT (order_id) DO UPDATE
		SET status = EXCLUDED.status,
		    aggregate_version = EXCLUDED.aggregate_version,
		    updated_at = now()
	`, r.OrderID, r.ProductID, r.Quantity, string(r.Status), r.AggregateVersion)
	if err != nil {
		return fmt.Errorf("upsert order reservation %d: %w", r.OrderID, err)
	}
	return nil
}

func scanProduct(row pgx.Row) (*Product, error) {
	var (
		p        Product
		priceStr string
		xminVal  int64
	)
	if err := row.Scan(
		&p.ID,
		&p.SKU,
		&p.Name,
		&priceStr,
		&p.AvailableQuantity,
		&p.ReservedQuantity,
		&p.UpdatedAt,
		&xminVal,
	); err != nil {
		return nil, err
	}

	price, err := decimal.NewFromString(priceStr)
	if err != nil {
		return nil, fmt.Errorf("parse price: %w", err)
	}
	p.Price = price
	p.Version = uint32(xminVal)
	return &p, nil
}
