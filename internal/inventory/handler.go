package inventory

import (
	_ "embed"
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/system-design/go-transactional-outbox/internal/platform/scalar"
)

//go:embed openapi.yaml
var openAPISpec []byte

type Handler struct {
	store *Store
}

func NewHandler(store *Store) *Handler {
	return &Handler{store: store}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	scalar.Register(mux, "Inventory API", openAPISpec)
	mux.HandleFunc("GET /api/products", h.list)
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	products, err := h.store.List(r.Context())
	if err != nil {
		slog.Error("list products", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list products"})
		return
	}
	writeJSON(w, http.StatusOK, products)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
