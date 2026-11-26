package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/system-design/go-transactional-outbox/internal/ordering"
	"github.com/system-design/go-transactional-outbox/internal/platform/db"
	"github.com/system-design/go-transactional-outbox/internal/platform/mq"
	"github.com/system-design/go-transactional-outbox/internal/platform/telemetry"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	port := env("PORT", "8080")
	dsn := env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/orderingdb?sslmode=disable")
	rabbitURL := env("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")

	pool, err := db.Connect(ctx, dsn)
	if err != nil {
		slog.Error("postgres connect failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	store := ordering.NewStore(pool)
	if err := store.Migrate(ctx); err != nil {
		slog.Error("migration failed", "err", err)
		os.Exit(1)
	}

	mqClient, err := mq.New(rabbitURL)
	if err != nil {
		slog.Warn("rabbitmq unavailable at startup; will dial on demand", "err", err)
	}
	defer func() { _ = mqClient.Close() }()

	metrics := ordering.NewMetrics(pool)
	relay := ordering.NewRelay(pool, mqClient)
	relay.SetMetrics(metrics)
	store.SetOutboxNotifier(relay.Notify)
	cleaner := ordering.NewCleaner(pool, metrics)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, "db unhealthy", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /metrics", metrics.Handler())
	ordering.NewHandler(store).RegisterRoutes(mux)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		relay.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		cleaner.Run(ctx)
	}()

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           telemetry.HTTPMiddleware(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	slog.Info("ordering-api listening", "addr", srv.Addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("server failed", "err", err)
		os.Exit(1)
	}
	wg.Wait()
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
