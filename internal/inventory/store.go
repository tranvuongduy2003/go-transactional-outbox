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

func (s *Store) Reserve(ctx context.Context, messageID uuid.UUID, consumer string, productID int64, quantity int) (alreadyProcessed bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `
		INSERT INTO inventory.processed_messages (message_id, consumer, processed_at)
		VALUES ($1, $2, now())
		ON CONFLICT DO NOTHING
	`, messageID, consumer)
	if err != nil {
		return false, fmt.Errorf("insert processed message: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return true, nil
	}

	p, err := scanProduct(tx.QueryRow(ctx, `
		SELECT id, sku, name, price::text, available_quantity, reserved_quantity, updated_at, xmin::text::bigint
		FROM inventory.products
		WHERE id = $1
	`, productID))
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrNotFound
	}
	if err != nil {
		return false, fmt.Errorf("get product %d: %w", productID, err)
	}

	if err := p.Reserve(quantity); err != nil {
		return false, err
	}

	var newVersion int64
	err = tx.QueryRow(ctx, `
		UPDATE inventory.products
		SET available_quantity = $2, reserved_quantity = $3, updated_at = $4
		WHERE id = $1 AND xmin = $5::text::xid
		RETURNING xmin::text::bigint
	`, p.ID, p.AvailableQuantity, p.ReservedQuantity, p.UpdatedAt, fmt.Sprintf("%d", p.Version)).Scan(&newVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrConflict
	}
	if err != nil {
		return false, err
	}

	return false, tx.Commit(ctx)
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
