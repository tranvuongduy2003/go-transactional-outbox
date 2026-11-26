package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestTraceContextPropagation(t *testing.T) {
	const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	parsed, ok := ParseTraceparent(incoming)
	if !ok {
		t.Fatalf("ParseTraceparent(%q) failed", incoming)
	}
	if parsed.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || parsed.SpanID != "00f067aa0ba902b7" {
		t.Fatalf("unexpected parsed TraceContext: %+v", parsed)
	}

	if _, ok := ParseTraceparent("00-00000000000000000000000000000000-00f067aa0ba902b7-01"); ok {
		t.Fatal("expected all-zero trace_id to be rejected")
	}

	var captured TraceContext
	handler := HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tc, ok := TraceFromContext(r.Context())
		if !ok {
			t.Fatal("expected TraceContext in request context")
		}
		captured = tc
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodPost, "/api/orders", nil)
	req.Header.Set(TraceparentHeader, incoming)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if captured.TraceID != parsed.TraceID {
		t.Fatalf("expected TraceID %s to be preserved, got %s", parsed.TraceID, captured.TraceID)
	}
	if captured.SpanID == parsed.SpanID {
		t.Fatal("expected HTTP middleware to create a new child SpanID")
	}

	// Simulate outbox -> AMQP -> consumer
	headers := InjectAMQPHeaders(ContextWithTrace(context.Background(), captured), nil)
	if _, ok := headers[TraceparentHeader].(string); !ok {
		t.Fatalf("expected traceparent in AMQP headers, got %+v", headers)
	}

	consumerCtx, consumerTC := ExtractAMQPHeaders(context.Background(), amqp.Table(headers))
	if consumerTC.TraceID != parsed.TraceID {
		t.Fatalf("expected consumer TraceID %s, got %s", parsed.TraceID, consumerTC.TraceID)
	}
	if consumerTC.SpanID == captured.SpanID {
		t.Fatal("expected consumer to create a new child SpanID")
	}
	if got, ok := TraceFromContext(consumerCtx); !ok || got.SpanID != consumerTC.SpanID {
		t.Fatalf("expected TraceContext in consumerCtx, got %+v (ok=%v)", got, ok)
	}
}
