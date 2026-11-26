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
	"github.com/system-design/go-transactional-outbox/internal/platform/telemetry"
)

const (
	exchangeName = "ordering.events"
	queueName    = "inventory.order-placed"
	consumerName = "inventory-consumer"
)

var routingKeys = []string{"order.placed", "order.cancelled"}

type OrderPlacedEvent struct {
	OrderID          int64     `json:"order_id"`
	ProductID        int64     `json:"product_id"`
	Quantity         int       `json:"quantity"`
	AggregateVersion int64     `json:"aggregate_version"`
	PlacedAt         time.Time `json:"placed_at"`
}

type OrderCancelledEvent struct {
	OrderID          int64     `json:"order_id"`
	ProductID        int64     `json:"product_id"`
	Quantity         int       `json:"quantity"`
	AggregateVersion int64     `json:"aggregate_version"`
	CancelledAt      time.Time `json:"cancelled_at"`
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

	for _, key := range routingKeys {
		if err := ch.QueueBind(queueName, key, exchangeName, false, nil); err != nil {
			return err
		}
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
	ctx, tc := telemetry.ExtractAMQPHeaders(ctx, d.Headers)

	msgID, err := uuid.Parse(d.MessageId)
	if err != nil {
		slog.Warn("invalid message ID", "trace_id", tc.TraceID, "err", err)
		_ = d.Ack(false)
		return
	}

	eventType := d.RoutingKey
	if eventType == "" {
		eventType = d.Type
	}

	switch eventType {
	case "order.placed":
		var evt OrderPlacedEvent
		if err := json.Unmarshal(d.Body, &evt); err != nil {
			slog.Warn("invalid order.placed payload", "trace_id", tc.TraceID, "message_id", msgID, "err", err)
			_ = d.Ack(false)
			return
		}
		res, err := c.store.HandleOrderPlaced(ctx, msgID, consumerName, evt)
		c.finishDelivery(d, tc.TraceID, msgID, evt.OrderID, eventType, res, err)
	case "order.cancelled":
		var evt OrderCancelledEvent
		if err := json.Unmarshal(d.Body, &evt); err != nil {
			slog.Warn("invalid order.cancelled payload", "trace_id", tc.TraceID, "message_id", msgID, "err", err)
			_ = d.Ack(false)
			return
		}
		res, err := c.store.HandleOrderCancelled(ctx, msgID, consumerName, evt)
		c.finishDelivery(d, tc.TraceID, msgID, evt.OrderID, eventType, res, err)
	default:
		slog.Warn("unknown event type, ignoring", "trace_id", tc.TraceID, "message_id", msgID, "event_type", eventType)
		_ = d.Ack(false)
	}
}

func (c *Consumer) finishDelivery(d amqp.Delivery, traceID string, msgID uuid.UUID, orderID int64, eventType string, res ProcessResult, err error) {
	if err != nil {
		if errors.Is(err, ErrInsufficientStock) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrInvalidInput) {
			slog.Warn("business rejection", "trace_id", traceID, "message_id", msgID, "order_id", orderID, "event_type", eventType, "err", err)
			_ = d.Ack(false)
			return
		}

		// ErrConflict hoặc lỗi DB tạm thời -> requeue để thử lại
		slog.Error("transient failure, requeuing", "trace_id", traceID, "message_id", msgID, "order_id", orderID, "event_type", eventType, "err", err)
		_ = d.Nack(false, true)
		return
	}

	switch {
	case res.AlreadyProcessed:
		slog.Info("duplicate message ignored", "trace_id", traceID, "message_id", msgID, "order_id", orderID, "event_type", eventType)
	case res.IgnoredOutOfOrder:
		slog.Info("out-of-order or stale event ignored", "trace_id", traceID, "message_id", msgID, "order_id", orderID, "event_type", eventType)
	default:
		slog.Info("processed order event", "trace_id", traceID, "message_id", msgID, "order_id", orderID, "event_type", eventType, "status", res.Status)
	}
	_ = d.Ack(false) // ack SAU khi commit DB
}
