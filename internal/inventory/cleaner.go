package inventory

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultCleanupInterval  = 1 * time.Hour
	defaultInboxRetention   = 14 * 24 * time.Hour
	defaultCleanupBatchSize = 1000
)

// Cleaner periodically deletes old inbox records in small batches.
// Retention should exceed the maximum possible message redelivery window.
type Cleaner struct {
	pool      *pgxpool.Pool
	interval  time.Duration
	retention time.Duration
	batchSize int
}

func NewCleaner(pool *pgxpool.Pool) *Cleaner {
	return &Cleaner{
		pool:      pool,
		interval:  defaultCleanupInterval,
		retention: defaultInboxRetention,
		batchSize: defaultCleanupBatchSize,
	}
}

func (c *Cleaner) Run(ctx context.Context) {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			deleted, err := c.CleanOnce(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				slog.Error("inbox cleanup failed", "err", err)
				continue
			}
			if deleted > 0 {
				slog.Info("cleaned old inbox messages", "deleted", deleted)
			}
		}
	}
}

// CleanOnce deletes processed inbox rows older than retention in batches of batchSize.
func (c *Cleaner) CleanOnce(ctx context.Context) (int64, error) {
	var totalDeleted int64
	for {
		if ctx.Err() != nil {
			return totalDeleted, ctx.Err()
		}

		tag, err := c.pool.Exec(ctx, `
			DELETE FROM inventory.processed_messages
			WHERE (message_id, consumer) IN (
				SELECT message_id, consumer
				FROM inventory.processed_messages
				WHERE processed_at < now() - $1::interval
				LIMIT $2
			)
		`, c.retention.String(), c.batchSize)
		if err != nil {
			return totalDeleted, err
		}

		rows := tag.RowsAffected()
		totalDeleted += rows
		if rows < int64(c.batchSize) {
			return totalDeleted, nil
		}
	}
}
