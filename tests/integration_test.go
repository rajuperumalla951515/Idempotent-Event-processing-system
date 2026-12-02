package tests

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/shared"
	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/worker"
)

func integrationDependencies(t *testing.T, redisAddress string) (*pgxpool.Pool, *worker.Processor, *shared.Metrics) {
	t.Helper()
	if os.Getenv("RUN_INTEGRATION") != "1" {
		t.Skip("set RUN_INTEGRATION=1 with PostgreSQL available to run integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Fatal("DATABASE_URL must be set when RUN_INTEGRATION=1")
	}
	pool, err := shared.OpenPostgres(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	registry := prometheus.NewRegistry()
	metrics := shared.NewMetrics(registry)
	idem := shared.NewIdempotencyManager(redisAddress, os.Getenv("REDIS_PASSWORD"), 100*time.Millisecond)
	t.Cleanup(func() { _ = idem.Close() })
	logger := shared.NewLogger("integration-test")
	return pool, worker.NewProcessor(pool, idem, metrics, logger, "integration-test", 0, false), metrics
}

func TestDuplicateAndPayloadMismatch(t *testing.T) {
	redisAddr := envOr("REDIS_ADDR", "localhost:6379")
	pool, processor, metrics := integrationDependencies(t, redisAddr)
	event := newEvent()
	t.Cleanup(func() { cleanupEvent(t, pool, event.EventID, event.PaymentID) })
	envelope := newEnvelope(t, event)
	ctx := context.Background()
	if err := processor.Handle(ctx, envelope); err != nil {
		t.Fatal(err)
	}
	if err := processor.Handle(ctx, envelope); err != nil {
		t.Fatal(err)
	}
	assertCount(t, pool, "orders", "payment_id", event.PaymentID, 1)
	assertOutboxCount(t, pool, event.PaymentID, 1)
	if got := testutil.ToFloat64(metrics.DuplicatesBlocked); got != 1 {
		t.Fatalf("expected one Redis duplicate block, got %v", got)
	}

	altered := event
	altered.Amount++
	if err := processor.Handle(ctx, newEnvelope(t, altered)); err != nil {
		t.Fatal(err)
	}
	assertCount(t, pool, "orders", "payment_id", event.PaymentID, 1)
	if got := testutil.ToFloat64(metrics.PayloadMismatch); got != 1 {
		t.Fatalf("expected one payload mismatch, got %v", got)
	}
}

func TestConcurrentPostgresFallback(t *testing.T) {
	pool, processor, metrics := integrationDependencies(t, "127.0.0.1:1")
	event := newEvent()
	t.Cleanup(func() { cleanupEvent(t, pool, event.EventID, event.PaymentID) })
	envelope := newEnvelope(t, event)
	const concurrentRequests = 50
	var group sync.WaitGroup
	errors := make(chan error, concurrentRequests)
	for range concurrentRequests {
		group.Add(1)
		go func() {
			defer group.Done()
			if err := processor.Handle(context.Background(), envelope); err != nil {
				errors <- err
			}
		}()
	}
	group.Wait()
	close(errors)
	for err := range errors {
		t.Error(err)
	}
	assertCount(t, pool, "orders", "payment_id", event.PaymentID, 1)
	assertOutboxCount(t, pool, event.PaymentID, 1)
	if got := testutil.ToFloat64(metrics.RedisFallbackExecutions); got != concurrentRequests {
		t.Fatalf("expected %d Redis fallback executions, got %v", concurrentRequests, got)
	}
}

func TestStaleFencingTokenCannotWrite(t *testing.T) {
	redisAddr := envOr("REDIS_ADDR", "localhost:6379")
	pool, processor, _ := integrationDependencies(t, redisAddr)
	event := newEvent()
	t.Cleanup(func() { cleanupEvent(t, pool, event.EventID, event.PaymentID) })
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `
		INSERT INTO orders (payment_id, amount_paise, currency, status, last_fencing_token)
		VALUES ($1, $2, $3, $4, 9223372036854775807)`,
		event.PaymentID, event.Amount, event.Currency, event.Status); err != nil {
		t.Fatal(err)
	}
	redisClient := redis.NewClient(&redis.Options{Addr: redisAddr, Password: os.Getenv("REDIS_PASSWORD")})
	t.Cleanup(func() { _ = redisClient.Close() })
	envelope := newEnvelope(t, event)
	if err := processor.Handle(ctx, envelope); err != nil {
		t.Fatal(err)
	}
	assertCount(t, pool, "processed_events", "event_id", event.EventID, 0)
	assertOutboxCount(t, pool, event.PaymentID, 0)
	if err := redisClient.Del(ctx, "idem:event:"+event.EventID).Err(); err != nil {
		t.Fatal(err)
	}
}

func newEvent() shared.PaymentEvent {
	id := fmt.Sprintf("evt-%d", time.Now().UnixNano())
	return shared.PaymentEvent{
		EventID: id, PaymentID: "pay-" + id, Amount: 4200, Currency: "INR", Status: "captured",
	}
}

func newEnvelope(t *testing.T, event shared.PaymentEvent) shared.Envelope {
	t.Helper()
	hash, err := shared.CanonicalHash(event)
	if err != nil {
		t.Fatal(err)
	}
	return shared.Envelope{Event: event, PayloadHash: hash}
}

func assertCount(t *testing.T, pool *pgxpool.Pool, table, column, value string, expected int) {
	t.Helper()
	var count int
	query := fmt.Sprintf("SELECT count(*) FROM %s WHERE %s = $1", table, column)
	if err := pool.QueryRow(context.Background(), query, value).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != expected {
		t.Fatalf("expected %d rows in %s, got %d", expected, table, count)
	}
}

func assertOutboxCount(t *testing.T, pool *pgxpool.Pool, paymentID string, expected int) {
	t.Helper()
	var count int
	if err := pool.QueryRow(context.Background(),
		"SELECT count(*) FROM outbox_events WHERE aggregate_id = $1", paymentID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != expected {
		t.Fatalf("expected %d outbox rows, got %d", expected, count)
	}
}

func cleanupEvent(t *testing.T, pool *pgxpool.Pool, eventID, paymentID string) {
	t.Helper()
	ctx := context.Background()
	_, _ = pool.Exec(ctx, "DELETE FROM outbox_events WHERE aggregate_id = $1", paymentID)
	_, _ = pool.Exec(ctx, "DELETE FROM orders WHERE payment_id = $1", paymentID)
	_, _ = pool.Exec(ctx, "DELETE FROM processed_events WHERE event_id = $1", eventID)
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
