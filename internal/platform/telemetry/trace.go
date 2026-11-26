package telemetry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"
)

const TraceparentHeader = "traceparent"

type contextKey struct{}

// TraceContext holds W3C Trace Context identifiers (version 00).
type TraceContext struct {
	TraceID string // 32 lowercase hex chars
	SpanID  string // 16 lowercase hex chars
	Flags   string // 2 lowercase hex chars
}

func (tc TraceContext) String() string {
	return fmt.Sprintf("00-%s-%s-%s", tc.TraceID, tc.SpanID, tc.Flags)
}

// NewTraceContext creates a new root W3C TraceContext.
func NewTraceContext() TraceContext {
	return TraceContext{
		TraceID: randomHex(16),
		SpanID:  randomHex(8),
		Flags:   "01",
	}
}

// NewChildSpan returns a new TraceContext with the same TraceID and a fresh SpanID.
func (tc TraceContext) NewChildSpan() TraceContext {
	if tc.TraceID == "" {
		return NewTraceContext()
	}
	flags := tc.Flags
	if flags == "" {
		flags = "01"
	}
	return TraceContext{
		TraceID: tc.TraceID,
		SpanID:  randomHex(8),
		Flags:   flags,
	}
}

// ParseTraceparent parses a W3C traceparent header value ("00-<trace_id>-<span_id>-<flags>").
func ParseTraceparent(header string) (TraceContext, bool) {
	parts := strings.Split(strings.TrimSpace(header), "-")
	if len(parts) != 4 || parts[0] != "00" {
		return TraceContext{}, false
	}
	traceID, spanID, flags := parts[1], parts[2], parts[3]
	if len(traceID) != 32 || !isHex(traceID) || isAllZero(traceID) {
		return TraceContext{}, false
	}
	if len(spanID) != 16 || !isHex(spanID) || isAllZero(spanID) {
		return TraceContext{}, false
	}
	if len(flags) != 2 || !isHex(flags) {
		return TraceContext{}, false
	}
	return TraceContext{
		TraceID: strings.ToLower(traceID),
		SpanID:  strings.ToLower(spanID),
		Flags:   strings.ToLower(flags),
	}, true
}

func ContextWithTrace(ctx context.Context, tc TraceContext) context.Context {
	return context.WithValue(ctx, contextKey{}, tc)
}

func TraceFromContext(ctx context.Context) (TraceContext, bool) {
	tc, ok := ctx.Value(contextKey{}).(TraceContext)
	return tc, ok
}

// TraceParentFromContext returns the W3C traceparent string from ctx, or "" if absent.
func TraceParentFromContext(ctx context.Context) string {
	tc, ok := TraceFromContext(ctx)
	if !ok {
		return ""
	}
	return tc.String()
}

// HTTPMiddleware extracts an incoming traceparent header (or starts a new trace)
// and attaches a child span to the request context.
func HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var tc TraceContext
		if parsed, ok := ParseTraceparent(r.Header.Get(TraceparentHeader)); ok {
			tc = parsed.NewChildSpan()
		} else {
			tc = NewTraceContext()
		}
		w.Header().Set(TraceparentHeader, tc.String())
		next.ServeHTTP(w, r.WithContext(ContextWithTrace(r.Context(), tc)))
	})
}

// InjectAMQPHeaders writes the traceparent header into an AMQP table.
func InjectAMQPHeaders(ctx context.Context, headers amqp.Table) amqp.Table {
	tp := TraceParentFromContext(ctx)
	if tp == "" {
		return headers
	}
	if headers == nil {
		headers = amqp.Table{}
	}
	headers[TraceparentHeader] = tp
	return headers
}

// ExtractAMQPHeaders extracts traceparent from AMQP delivery headers and returns
// a context with a child span.
func ExtractAMQPHeaders(ctx context.Context, headers amqp.Table) (context.Context, TraceContext) {
	if headers != nil {
		if raw, ok := headers[TraceparentHeader]; ok {
			if s, ok := raw.(string); ok {
				if parsed, ok := ParseTraceparent(s); ok {
					child := parsed.NewChildSpan()
					return ContextWithTrace(ctx, child), child
				}
			}
		}
	}
	tc := NewTraceContext()
	return ContextWithTrace(ctx, tc), tc
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func isAllZero(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] != '0' {
			return false
		}
	}
	return true
}
