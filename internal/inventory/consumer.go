package inventory

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/system-design/go-transactional-outbox/internal/platform/mq"
)

const (
	exchangeName = "ordering.events"
	queueName    = "inventory.order-placed"
	routingKey   = "order.placed"
	consumerName = "inventory-consumer"
)

type orderPlacedEvent struct {
	OrderID   int64     `json:"order_id"`
	ProductID int64     `json:"product_id"`
	Quantity  int       `json:"quantity"`
	PlacedAt  time.Time `json:"placed_at"`
}

type Consumer struct {
	mq    *mq.Client
	store *Store
}

func NewConsumer(mqClient *mq.Client, store *Store) *Consumer {
	return &Consumer{mq: mqClient, store: store}
}

func (c *Consumer) Run(ctx context.Context) {
	for {
		if err := c.consume(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("consumer disconnected, retrying in 2s", "queue", queueName, "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func (c *Consumer) consume(ctx context.Context) error {
	ch, err := c.mq.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	err = ch.Qos(10, 0, false)
	if err != nil {
		return err
	}

	err = ch.ExchangeDeclare(exchangeName, "topic", true, false, false, false, nil)
	if err != nil {
		return err
	}

	if _, err := ch.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		return err
	}

	err = ch.QueueBind(queueName, routingKey, exchangeName, false, nil)
	if err != nil {
		return err
	}

	deliveries, err := ch.Consume(queueName, consumerName, false, false, false, false, nil)
	if err != nil {
		return err
	}

	slog.Info("consuming queue", "queue", queueName)
	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			c.handle(ctx, d)
		}
	}
}

func (c *Consumer) handle(ctx context.Context, d amqp.Delivery) {
	msgID, err := uuid.Parse(d.MessageId)
	if err != nil {
		slog.Warn("invalid message ID", "err", err)
		_ = d.Ack(false)
		return
	}

	var evt orderPlacedEvent
	if err := json.Unmarshal(d.Body, &evt); err != nil {
		slog.Warn("invalid order_placed payload", "err", err)
		_ = d.Ack(false)
		return
	}

	dup, err := c.store.Reserve(ctx, msgID, consumerName, evt.ProductID, evt.Quantity)
	if err != nil {
		if errors.Is(err, ErrInsufficientStock) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrInvalidInput) {
			slog.Warn("business rejection", "message_id", msgID, "order_id", evt.OrderID, "err", err)
			_ = d.Ack(false)
			return
		}

		// ErrConflict hoặc lỗi DB tạm thời -> requeue để thử lại
		slog.Error("transient failure, requeuing", "message_id", msgID, "order_id", evt.OrderID, "err", err)
		_ = d.Nack(false, true)
		return
	}

	if dup {
		slog.Info("duplicate message ignored", "message_id", msgID)
	} else {
		slog.Info("reserved stock for order", "message_id", msgID, "order_id", evt.OrderID, "product_id", evt.ProductID, "quantity", evt.Quantity)
	}
	_ = d.Ack(false) // ack SAU khi commit DB
}
