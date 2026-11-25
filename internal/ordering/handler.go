package ordering

import (
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/shopspring/decimal"
	"github.com/system-design/go-transactional-outbox/internal/platform/mq"
	"github.com/system-design/go-transactional-outbox/internal/platform/scalar"
)

//go:embed openapi.yaml
var openAPISpec []byte

type orderPlacedEvent struct {
	OrderID   int64     `json:"order_id"`
	ProductID int64     `json:"product_id"`
	Quantity  int       `json:"quantity"`
	PlacedAt  time.Time `json:"placed_at"`
}

type placeOrderRequest struct {
	CustomerName string          `json:"customer_name"`
	ProductID    int64           `json:"product_id"`
	Quantity     int             `json:"quantity"`
	UnitPrice    decimal.Decimal `json:"unit_price"`
}

type Handler struct {
	store *Store
	mq    *mq.Client
}

func NewHandler(store *Store, mqClient *mq.Client) *Handler {
	return &Handler{store: store, mq: mqClient}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	scalar.Register(mux, "Ordering API", openAPISpec)
	mux.HandleFunc("GET /api/orders", h.list)
	mux.HandleFunc("POST /api/orders", h.place)
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	orders, err := h.store.List(r.Context())
	if err != nil {
		slog.Error("list orders", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list orders"})
		return
	}
	writeJSON(w, http.StatusOK, orders)
}

func (h *Handler) place(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	var req placeOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json body"})
		return
	}

	o, err := NewOrder(req.CustomerName, req.ProductID, req.Quantity, req.UnitPrice)
	if err != nil {
		if errors.Is(err, ErrInvalidInput) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	if err := h.store.Create(r.Context(), o); err != nil {
		slog.Error("create order", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to save order"})
		return
	}

	if err := h.publishOrderPlaced(r, o); err != nil {
		slog.Error("publish order_placed failed after db commit", "order_id", o.ID, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "order saved, but failed to publish event"})
		return
	}

	writeJSON(w, http.StatusCreated, o)
}

func (h *Handler) publishOrderPlaced(r *http.Request, o *Order) error {
	ch, err := h.mq.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	if _, err := ch.QueueDeclare("order-placed", true, false, false, false, nil); err != nil {
		return err
	}

	body, err := json.Marshal(orderPlacedEvent{
		OrderID:   o.ID,
		ProductID: o.ProductID,
		Quantity:  o.Quantity,
		PlacedAt:  o.CreatedAt,
	})
	if err != nil {
		return err
	}

	return ch.PublishWithContext(r.Context(), "", "order-placed", false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        body,
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
