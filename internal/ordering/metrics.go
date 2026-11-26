package ordering

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Metrics tracks outbox relay and cleanup counters and queries live DB gauges on scrape.
type Metrics struct {
	pool           *pgxpool.Pool
	publishedTotal atomic.Uint64
	failedTotal    atomic.Uint64
	cleanedTotal   atomic.Uint64
}

func NewMetrics(pool *pgxpool.Pool) *Metrics {
	return &Metrics{pool: pool}
}

func (m *Metrics) IncPublished() {
	m.publishedTotal.Add(1)
}

func (m *Metrics) IncFailed() {
	m.failedTotal.Add(1)
}

func (m *Metrics) AddCleaned(n uint64) {
	m.cleanedTotal.Add(n)
}

func (m *Metrics) queryPendingStats(ctx context.Context) (pending int64, oldestAgeSeconds float64, err error) {
	err = m.pool.QueryRow(ctx, `
		SELECT
			COUNT(*),
			COALESCE(EXTRACT(EPOCH FROM (now() - MIN(occurred_at))), 0)
		FROM ordering.outbox_messages
		WHERE processed_at IS NULL
		  AND failed_at IS NULL
	`).Scan(&pending, &oldestAgeSeconds)
	return pending, oldestAgeSeconds, err
}

// Handler exposes outbox metrics in Prometheus text exposition format.
func (m *Metrics) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		pending, oldestAge, err := m.queryPendingStats(r.Context())
		if err != nil {
			http.Error(w, fmt.Sprintf("query outbox metrics: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprintf(w, "# HELP outbox_pending Number of unprocessed, non-failed outbox messages.\n")
		fmt.Fprintf(w, "# TYPE outbox_pending gauge\n")
		fmt.Fprintf(w, "outbox_pending %d\n", pending)

		fmt.Fprintf(w, "# HELP outbox_oldest_pending_age_seconds Age in seconds of the oldest pending outbox message.\n")
		fmt.Fprintf(w, "# TYPE outbox_oldest_pending_age_seconds gauge\n")
		fmt.Fprintf(w, "outbox_oldest_pending_age_seconds %.3f\n", oldestAge)

		fmt.Fprintf(w, "# HELP outbox_published_total Total number of outbox messages published and confirmed.\n")
		fmt.Fprintf(w, "# TYPE outbox_published_total counter\n")
		fmt.Fprintf(w, "outbox_published_total %d\n", m.publishedTotal.Load())

		fmt.Fprintf(w, "# HELP outbox_failed_total Total number of outbox message publish failures.\n")
		fmt.Fprintf(w, "# TYPE outbox_failed_total counter\n")
		fmt.Fprintf(w, "outbox_failed_total %d\n", m.failedTotal.Load())

		fmt.Fprintf(w, "# HELP outbox_cleaned_total Total number of old processed outbox messages deleted.\n")
		fmt.Fprintf(w, "# TYPE outbox_cleaned_total counter\n")
		fmt.Fprintf(w, "outbox_cleaned_total %d\n", m.cleanedTotal.Load())
	}
}
