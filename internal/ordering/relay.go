package ordering

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/system-design/go-transactional-outbox/internal/platform/mq"
)

const exchangeName = "ordering.events"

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
	rows, err := r.pool.Query(ctx, `
		SELECT id, type, payload, occurred_at
		FROM ordering.outbox_messages
		WHERE processed_at IS NULL
		ORDER BY occurred_at
		LIMIT 20
	`)
	if err != nil {
		return err
	}
	var batch []OutboxMessage
	for rows.Next() {
		var m OutboxMessage
		if err := rows.Scan(&m.ID, &m.Type, &m.Payload, &m.OccurredAt); err != nil {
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
		err := publishConfirmed(ctx, ch, returns, msg)
		if err != nil {
			return err
		}

		if _, err := r.pool.Exec(ctx,
			`UPDATE ordering.outbox_messages SET processed_at = now() WHERE id = $1`,
			msg.ID,
		); err != nil {
			return err
		}
	}

	return nil
}

func publishConfirmed(ctx context.Context, ch *amqp.Channel, returns <-chan amqp.Return, msg OutboxMessage) error {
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
