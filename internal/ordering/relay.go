package ordering

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/system-design/go-transactional-outbox/internal/platform/mq"
)

const (
	exchangeName = "ordering.events"
	maxAttempts  = 5
	maxBackoff   = 5 * time.Minute
)

type Relay struct {
	pool *pgxpool.Pool
	mq   *mq.Client
}

func NewRelay(pool *pgxpool.Pool, mqClient *mq.Client) *Relay {
	return &Relay{pool: pool, mq: mqClient}
}

func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.processBatch(ctx); err != nil {
				slog.Error("outbox relay failed; will retry", "err", err)
			}
		}
	}
}

func (r *Relay) processBatch(ctx context.Context) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, type, payload, occurred_at, attempt_count
		FROM ordering.outbox_messages
		WHERE processed_at IS NULL
			AND failed_at IS NULL
			AND (next_attempt_at IS NULL OR next_attempt_at <= now())
		ORDER BY occurred_at, id
		LIMIT 20
		FOR UPDATE SKIP LOCKED;
	`)
	if err != nil {
		return err
	}
	var batch []OutboxMessage
	for rows.Next() {
		var m OutboxMessage
		if err := rows.Scan(&m.ID, &m.Type, &m.Payload, &m.OccurredAt, &m.AttemptCount); err != nil {
			rows.Close()
			return err
		}
		batch = append(batch, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(batch) == 0 {
		return err
	}

	ch, err := r.mq.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	if err := ch.ExchangeDeclare(exchangeName, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("enable confirm mode: %w", err)
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))

	for _, msg := range batch {
		if err := publishConfirmed(ctx, ch, returns, msg); err != nil {
			// Nếu lỗi là do mất kết nối broker hoặc context bị hủy,
			// dừng vòng lặp sớm thay vì tăng attempt_count của mọi message.
			if ctx.Err() != nil || isBrokerConnectionError(err) {
				return err
			}

			attempts := msg.AttemptCount + 1
			if attempts >= maxAttempts {
				slog.Error("outbox message moved to dead-letter", "message_id", msg.ID, "type", msg.Type, "attempts", attempts, "err", err)
				if _, execErr := tx.Exec(ctx, `
					UPDATE ordering.outbox_messages
					SET attempt_count = $2, last_error = $3, failed_at = now()
					WHERE id = $1
				`, msg.ID, attempts, err.Error()); execErr != nil {
					return execErr
				}
			} else {
				backoff := min(time.Duration(1<<attempts)*time.Second, maxBackoff)
				slog.Warn("outbox message publish failed, scheduling retry", "message_id", msg.ID, "type", msg.Type, "attempt", attempts, "backoff", backoff, "err", err)
				if _, execErr := tx.Exec(ctx, `
					UPDATE ordering.outbox_messages
					SET attempt_count = $2, last_error = $3, next_attempt_at = now() + $4::interval
					WHERE id = $1
				`, msg.ID, attempts, err.Error(), backoff.String()); execErr != nil {
					return execErr
				}
			}
			continue
		}

		if _, err := tx.Exec(ctx,
			`UPDATE ordering.outbox_messages SET processed_at = now() WHERE id = $1`,
			msg.ID,
		); err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

func publishConfirmed(ctx context.Context, ch *amqp.Channel, returns <-chan amqp.Return, msg OutboxMessage) error {
	// Xả return cũ (nếu có) trước khi publish message mới trên cùng channel.
	select {
	case <-returns:
	default:
	}

	dc, err := ch.PublishWithDeferredConfirmWithContext(
		ctx,
		exchangeName,
		msg.Type, // routing key: "order.placed"
		true,     // mandatory: true -> trả về qua returns nếu không có queue nào bind
		false,
		amqp.Publishing{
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
