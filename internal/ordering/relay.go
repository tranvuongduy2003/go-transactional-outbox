package ordering

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/system-design/go-transactional-outbox/internal/platform/mq"
	"github.com/system-design/go-transactional-outbox/internal/platform/telemetry"
)

const (
	exchangeName           = "ordering.events"
	outboxNotifyChannel    = "outbox_events"
	maxAttempts            = 5
	maxBackoff             = 5 * time.Minute
	defaultBatchSize       = 20
	defaultMinPollInterval = 1 * time.Second
	defaultMaxPollInterval = 10 * time.Second
)

type Relay struct {
	pool            *pgxpool.Pool
	mq              *mq.Client
	metrics         *Metrics
	notify          chan struct{}
	batchSize       int
	minPollInterval time.Duration
	maxPollInterval time.Duration
}

func NewRelay(pool *pgxpool.Pool, mqClient *mq.Client) *Relay {
	return &Relay{
		pool:            pool,
		mq:              mqClient,
		notify:          make(chan struct{}, 1),
		batchSize:       defaultBatchSize,
		minPollInterval: defaultMinPollInterval,
		maxPollInterval: defaultMaxPollInterval,
	}
}

// SetMetrics attaches a Metrics collector to record published and failed counts.
func (r *Relay) SetMetrics(m *Metrics) {
	r.metrics = m
}

// Notify wakes the relay to poll immediately without blocking the caller.
func (r *Relay) Notify() {
	select {
	case r.notify <- struct{}{}:
	default:
	}
}

func (r *Relay) Run(ctx context.Context) {
	var wg sync.WaitGroup
	if r.pool != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.listenLoop(ctx)
		}()
	}

	r.runLoop(ctx, r.processBatch)
	wg.Wait()
}

func (r *Relay) listenLoop(ctx context.Context) {
	const retryDelay = 2 * time.Second

	for {
		if ctx.Err() != nil {
			return
		}

		if err := r.listenOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Warn("outbox postgres listener disconnected; retrying", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(retryDelay):
			}
		}
	}
}

func (r *Relay) listenOnce(ctx context.Context) error {
	conn, err := r.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire listen conn: %w", err)
	}
	defer func() {
		unlistenCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, unlistenErr := conn.Exec(unlistenCtx, "UNLISTEN "+outboxNotifyChannel); unlistenErr != nil {
			_ = conn.Conn().Close(unlistenCtx)
		}
		conn.Release()
	}()

	if _, err := conn.Exec(ctx, "LISTEN "+outboxNotifyChannel); err != nil {
		return fmt.Errorf("listen %s: %w", outboxNotifyChannel, err)
	}

	// Wake once after (re)subscribing so messages inserted before LISTEN are picked up.
	r.Notify()

	for {
		if _, err := conn.Conn().WaitForNotification(ctx); err != nil {
			return fmt.Errorf("wait for notification: %w", err)
		}
		r.Notify()
	}
}

func (r *Relay) runLoop(ctx context.Context, process func(context.Context) (int, error)) {
	interval := r.minPollInterval
	timer := time.NewTimer(interval)
	defer timer.Stop()

	for {
		if ctx.Err() != nil {
			return
		}

		count, err := process(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("outbox relay failed; will retry", "err", err)
			interval = min(interval*2, r.maxPollInterval)
		} else if count >= r.batchSize {
			// Full batch: reset interval and poll the next batch immediately.
			interval = r.minPollInterval
			continue
		} else if count > 0 {
			interval = r.minPollInterval
		} else {
			interval = min(interval*2, r.maxPollInterval)
		}

		timer.Reset(interval)
		select {
		case <-ctx.Done():
			return
		case <-r.notify:
			interval = r.minPollInterval
		case <-timer.C:
		}
	}
}

func (r *Relay) processBatch(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, type, payload, occurred_at, attempt_count, trace_parent
		FROM ordering.outbox_messages
		WHERE processed_at IS NULL
			AND failed_at IS NULL
			AND (next_attempt_at IS NULL OR next_attempt_at <= now())
		ORDER BY occurred_at, id
		LIMIT $1
		FOR UPDATE SKIP LOCKED;
	`, r.batchSize)
	if err != nil {
		return 0, err
	}
	var batch []OutboxMessage
	for rows.Next() {
		var m OutboxMessage
		if err := rows.Scan(&m.ID, &m.Type, &m.Payload, &m.OccurredAt, &m.AttemptCount, &m.TraceParent); err != nil {
			rows.Close()
			return 0, err
		}
		batch = append(batch, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(batch) == 0 {
		return 0, err
	}

	ch, err := r.mq.Channel()
	if err != nil {
		return 0, err
	}
	defer ch.Close()

	if err := ch.ExchangeDeclare(exchangeName, "topic", true, false, false, false, nil); err != nil {
		return 0, err
	}
	if err := ch.Confirm(false); err != nil {
		return 0, fmt.Errorf("enable confirm mode: %w", err)
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))

	for _, msg := range batch {
		if err := publishConfirmed(ctx, ch, returns, msg); err != nil {
			// Nếu lỗi là do mất kết nối broker hoặc context bị hủy,
			// dừng vòng lặp sớm thay vì tăng attempt_count của mọi message.
			if ctx.Err() != nil || isBrokerConnectionError(err) {
				return 0, err
			}

			if r.metrics != nil {
				r.metrics.IncFailed()
			}
			attempts := msg.AttemptCount + 1
			if attempts >= maxAttempts {
				slog.Error("outbox message moved to dead-letter", "message_id", msg.ID, "type", msg.Type, "attempts", attempts, "err", err)
				if _, execErr := tx.Exec(ctx, `
					UPDATE ordering.outbox_messages
					SET attempt_count = $2, last_error = $3, failed_at = now()
					WHERE id = $1
				`, msg.ID, attempts, err.Error()); execErr != nil {
					return 0, execErr
				}
			} else {
				backoff := min(time.Duration(1<<attempts)*time.Second, maxBackoff)
				slog.Warn("outbox message publish failed, scheduling retry", "message_id", msg.ID, "type", msg.Type, "attempt", attempts, "backoff", backoff, "err", err)
				if _, execErr := tx.Exec(ctx, `
					UPDATE ordering.outbox_messages
					SET attempt_count = $2, last_error = $3, next_attempt_at = now() + $4::interval
					WHERE id = $1
				`, msg.ID, attempts, err.Error(), backoff.String()); execErr != nil {
					return 0, execErr
				}
			}
			continue
		}

		if _, err := tx.Exec(ctx,
			`UPDATE ordering.outbox_messages SET processed_at = now() WHERE id = $1`,
			msg.ID,
		); err != nil {
			return 0, err
		}
		if r.metrics != nil {
			r.metrics.IncPublished()
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(batch), nil
}

func publishConfirmed(ctx context.Context, ch *amqp.Channel, returns <-chan amqp.Return, msg OutboxMessage) error {
	// Xả return cũ (nếu có) trước khi publish message mới trên cùng channel.
	select {
	case <-returns:
	default:
	}

	pubCtx := ctx
	if msg.TraceParent != nil {
		if tc, ok := telemetry.ParseTraceparent(*msg.TraceParent); ok {
			pubCtx = telemetry.ContextWithTrace(ctx, tc.NewChildSpan())
		}
	}

	dc, err := ch.PublishWithDeferredConfirmWithContext(
		ctx,
		exchangeName,
		msg.Type, // routing key: "order.placed"
		true,     // mandatory: true -> trả về qua returns nếu không có queue nào bind
		false,
		amqp.Publishing{
			Headers:      telemetry.InjectAMQPHeaders(pubCtx, nil),
			MessageId:    msg.ID.String(),
			Type:         msg.Type,
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent, // ghi xuống đĩa (DeliveryMode = 2)
			Timestamp:    msg.OccurredAt,
			Body:         msg.Payload,
		},
	)
	if err != nil {
		return fmt.Errorf("publish: %w", err)
	}

	ack, err := dc.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait confirm: %w", err)
	}
	if !ack {
		return errors.New("broker nacked message")
	}

	// RabbitMQ gửi basic.return TRƯỚC basic.ack khi mandatory = true và unroutable
	select {
	case ret := <-returns:
		return fmt.Errorf("unroutable message (reply=%d %s)", ret.ReplyCode, ret.ReplyText)
	default:
		return nil
	}
}

func isBrokerConnectionError(err error) bool {
	if errors.Is(err, amqp.ErrClosed) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var amqpErr *amqp.Error
	if errors.As(err, &amqpErr) {
		return amqpErr.Code == amqp.ConnectionForced || amqpErr.Code == amqp.ChannelError
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}
