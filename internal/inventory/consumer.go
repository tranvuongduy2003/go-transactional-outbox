package inventory

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/system-design/go-transactional-outbox/internal/platform/mq"
)

const queueName = "order-placed"

type orderPlacedEvent struct {
	OrderID   int64     `json:"order_id"`
	ProductID int64     `json:"product_id"`
	Quantity  int       `json:"quantity"`
	PlacedAt  time.Time `json:"placed_at"`
}

// Consumer listens for OrderPlaced events and reserves product stock.
// TODO (Inbox pattern): record message_id in inventory.processed_messages inside the
// same Postgres transaction as Product.Reserve to make consumption idempotent.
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

	if _, err := ch.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		return err
	}

	deliveries, err := ch.Consume(queueName, "inventory-consumer", false, false, false, false, nil)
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
	var evt orderPlacedEvent
	if err := json.Unmarshal(d.Body, &evt); err != nil {
		slog.Warn("invalid order_placed payload", "err", err)
		_ = d.Nack(false, false)
		return
	}

	p, err := c.store.Get(ctx, evt.ProductID)
	if err != nil {
		slog.Warn("load product for order failed", "product_id", evt.ProductID, "order_id", evt.OrderID, "err", err)
		_ = d.Nack(false, false)
		return
	}

	if err := p.Reserve(evt.Quantity); err != nil {
		slog.Warn("reserve stock rejected", "product_id", evt.ProductID, "order_id", evt.OrderID, "err", err)
		_ = d.Nack(false, false)
		return
	}

	if err := c.store.Update(ctx, p); err != nil {
		slog.Error("save reserved stock failed", "product_id", evt.ProductID, "order_id", evt.OrderID, "err", err)
		_ = d.Nack(false, false)
		return
	}

	slog.Info("reserved stock for order", "order_id", evt.OrderID, "product_id", evt.ProductID, "quantity", evt.Quantity)
	_ = d.Ack(false)
}
