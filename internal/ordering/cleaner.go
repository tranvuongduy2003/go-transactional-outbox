package ordering

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultCleanupInterval  = 1 * time.Hour
	defaultOutboxRetention  = 7 * 24 * time.Hour
	defaultCleanupBatchSize = 1000
)

// Cleaner periodically deletes old processed outbox messages in small batches
// to avoid long table locks and WAL bloat.
type Cleaner struct {
	pool      *pgxpool.Pool
	metrics   *Metrics
	interval  time.Duration
	retention time.Duration
	batchSize int
}

func NewCleaner(pool *pgxpool.Pool, metrics *Metrics) *Cleaner {
	return &Cleaner{
		pool:      pool,
		metrics:   metrics,
		interval:  defaultCleanupInterval,
		retention: defaultOutboxRetention,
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
				slog.Error("outbox cleanup failed", "err", err)
				continue
			}
			if deleted > 0 {
				slog.Info("cleaned old outbox messages", "deleted", deleted)
			}
		}
	}
}

// CleanOnce deletes all processed outbox rows older than retention in batches of batchSize.
func (c *Cleaner) CleanOnce(ctx context.Context) (int64, error) {
	var totalDeleted int64
	for {
		if ctx.Err() != nil {
			return totalDeleted, ctx.Err()
		}

		tag, err := c.pool.Exec(ctx, `
			DELETE FROM ordering.outbox_messages
			WHERE id IN (
				SELECT id
				FROM ordering.outbox_messages
				WHERE processed_at < now() - $1::interval
				LIMIT $2
			)
		`, c.retention.String(), c.batchSize)
		if err != nil {
			return totalDeleted, err
		}

		rows := tag.RowsAffected()
		totalDeleted += rows
		if c.metrics != nil && rows > 0 {
			c.metrics.AddCleaned(uint64(rows))
		}
		if rows < int64(c.batchSize) {
			return totalDeleted, nil
		}
	}
}
