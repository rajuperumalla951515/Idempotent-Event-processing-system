package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"

	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/shared"
)

type consoleMetricSummary struct {
	WebhooksReceived        float64 `json:"webhooks_received_total"`
	WebhooksPerSecond       float64 `json:"webhooks_per_second"`
	DuplicatesBlocked       float64 `json:"idempotency_duplicates_blocked_total"`
	DeduplicationEfficiency float64 `json:"deduplication_efficiency"`
	PayloadMismatches       float64 `json:"idempotency_payload_mismatch_total"`
	RedisFallbackExecutions float64 `json:"redis_fallback_executions_total"`
}

type consoleHealthCheck struct {
	Status    string  `json:"status"`
	LatencyMS float64 `json:"latency_ms"`
}

type consoleOverviewResponse struct {
	Metrics        consoleMetricSummary `json:"metrics"`
	Kafka          consoleHealthCheck   `json:"kafka"`
	Redis          consoleRedisHealth   `json:"redis"`
	Postgres       consoleHealthCheck   `json:"postgres"`
	WorkerReplicas int                  `json:"worker_replicas"`
	GoRuntime      string               `json:"go_runtime"`
	PrometheusURL  string               `json:"prometheus_url"`
}

type consoleRedisHealth struct {
	Status          string  `json:"status"`
	Available       bool    `json:"available"`
	CircuitOpen     bool    `json:"circuit_open"`
	SimulatedOutage bool    `json:"simulated_outage"`
	LatencyMS       float64 `json:"latency_ms"`
	FencingToken    int64   `json:"fencing_token"`
}

type consoleEventRow struct {
	EventID       string          `json:"event_id"`
	PaymentID     string          `json:"payment_id"`
	OrderID       string          `json:"order_id"`
	AmountPaise   int64           `json:"amount_paise"`
	Currency      string          `json:"currency"`
	Status        string          `json:"status"`
	FencingToken  int64           `json:"fencing_token"`
	PayloadHash   string          `json:"payload_hash"`
	LockLayer     string          `json:"lock_layer"`
	CreatedAt     time.Time       `json:"created_at"`
	Payload       json.RawMessage `json:"payload"`
	CanonicalJSON string          `json:"canonical_json"`
}

type consoleRedisLockRow struct {
	EventID      string `json:"event_id"`
	Status       string `json:"status"`
	PayloadHash  string `json:"payload_hash"`
	FencingToken int64  `json:"fencing_token"`
	TTLMS        int64  `json:"ttl_ms"`
}

type consoleRedisLocksResponse struct {
	Available       bool                  `json:"available"`
	CircuitOpen     bool                  `json:"circuit_open"`
	SimulatedOutage bool                  `json:"simulated_outage"`
	FencingToken    int64                 `json:"fencing_token"`
	Locks           []consoleRedisLockRow `json:"locks"`
}

type workbenchRequest struct {
	Mode    string          `json:"mode"`
	Count   int             `json:"count"`
	Payload json.RawMessage `json:"payload"`
}

type workbenchPayload struct {
	EventID     string          `json:"event_id"`
	PaymentID   string          `json:"payment_id"`
	AmountPaise int64           `json:"amount_paise"`
	Currency    string          `json:"currency"`
	Status      string          `json:"status"`
	Metadata    json.RawMessage `json:"metadata,omitempty"`
}

type workbenchFireResponse struct {
	Mode              string         `json:"mode"`
	EventID           string         `json:"event_id"`
	PaymentID         string         `json:"payment_id"`
	Requests          int            `json:"requests"`
	Accepted          int            `json:"accepted"`
	Rejected          int            `json:"rejected"`
	TransportErrors   int            `json:"transport_errors"`
	StatusCounts      map[string]int `json:"status_counts"`
	LatencyMS         float64        `json:"latency_ms"`
	KafkaPartitionKey string         `json:"kafka_partition_key"`
	LockLayer         string         `json:"lock_layer"`
	Signature         string         `json:"signature"`
	CanonicalJSON     string         `json:"canonical_json"`
}

type workbenchResult struct {
	status int
	err    error
}

func (s *Server) consoleOverview(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 4*time.Second)
	defer cancel()

	overview := consoleOverviewResponse{
		PrometheusURL: "http://localhost:9090/graph",
	}
	metrics := []struct {
		key        string
		expression string
	}{
		{"webhooks", "sum(webhooks_received_total)"},
		{"rate", "sum(rate(webhooks_received_total[1m]))"},
		{"duplicates", "sum(idempotency_duplicates_blocked_total)"},
		{"mismatches", "sum(idempotency_payload_mismatch_total)"},
		{"fallbacks", "sum(redis_fallback_executions_total)"},
		{"workers", `sum(up{job="payment-worker"})`},
	}
	type metricResult struct {
		key   string
		value float64
		err   error
	}
	metricResults := make(chan metricResult, len(metrics))
	var group sync.WaitGroup
	for _, metric := range metrics {
		group.Add(1)
		go func(metric struct {
			key        string
			expression string
		}) {
			defer group.Done()
			value, err := s.queryPrometheus(ctx, metric.expression)
			metricResults <- metricResult{key: metric.key, value: value, err: err}
		}(metric)
	}
	group.Wait()
	close(metricResults)
	for result := range metricResults {
		if result.err != nil {
			s.adminError(c, "could not query console metrics", result.err)
			c.JSON(http.StatusBadGateway, gin.H{"error": "metrics service unavailable"})
			return
		}
		switch result.key {
		case "webhooks":
			overview.Metrics.WebhooksReceived = result.value
		case "rate":
			overview.Metrics.WebhooksPerSecond = result.value
		case "duplicates":
			overview.Metrics.DuplicatesBlocked = result.value
		case "mismatches":
			overview.Metrics.PayloadMismatches = result.value
		case "fallbacks":
			overview.Metrics.RedisFallbackExecutions = result.value
		case "workers":
			overview.WorkerReplicas = int(result.value)
		}
	}
	if overview.Metrics.WebhooksReceived > 0 {
		overview.Metrics.DeduplicationEfficiency = overview.Metrics.DuplicatesBlocked /
			overview.Metrics.WebhooksReceived * 100
	}
	overview.GoRuntime = runtime.Version()

	type healthResult struct {
		name  string
		check consoleHealthCheck
		redis consoleRedisHealth
	}
	healthResults := make(chan healthResult, 3)
	group.Add(1)
	go func() {
		defer group.Done()
		healthResults <- healthResult{name: "kafka", check: s.kafkaHealth(ctx)}
	}()
	group.Add(1)
	go func() {
		defer group.Done()
		healthResults <- healthResult{name: "postgres", check: s.postgresHealth(ctx)}
	}()
	group.Add(1)
	go func() {
		defer group.Done()
		healthResults <- healthResult{name: "redis", redis: s.redisHealth(ctx)}
	}()
	group.Wait()
	close(healthResults)
	for result := range healthResults {
		switch result.name {
		case "kafka":
			overview.Kafka = result.check
		case "postgres":
			overview.Postgres = result.check
		case "redis":
			overview.Redis = result.redis
		}
	}
	c.JSON(http.StatusOK, overview)
}

func (s *Server) kafkaHealth(ctx context.Context) consoleHealthCheck {
	for _, broker := range s.kafkaBrokers {
		probeCtx, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
		started := time.Now()
		connection, err := kafka.DialContext(probeCtx, "tcp", broker)
		cancel()
		if err != nil {
			continue
		}
		_ = connection.Close()
		return consoleHealthCheck{Status: "CONNECTED", LatencyMS: float64(time.Since(started).Microseconds()) / 1000}
	}
	return consoleHealthCheck{Status: "UNAVAILABLE"}
}

func (s *Server) postgresHealth(ctx context.Context) consoleHealthCheck {
	if s.database == nil {
		return consoleHealthCheck{Status: "UNAVAILABLE"}
	}
	started := time.Now()
	if err := s.database.Ping(ctx); err != nil {
		s.log(slog.LevelWarn, "postgres health probe failed", "", 0, "error", err.Error())
		return consoleHealthCheck{Status: "UNAVAILABLE"}
	}
	return consoleHealthCheck{Status: "ACID_READY", LatencyMS: float64(time.Since(started).Microseconds()) / 1000}
}

func (s *Server) redisHealth(ctx context.Context) consoleRedisHealth {
	if s.idempotency == nil {
		return consoleRedisHealth{Status: "UNAVAILABLE"}
	}
	state, err := s.idempotency.Health(ctx)
	if err != nil {
		s.log(slog.LevelWarn, "redis health probe failed", "", 0, "error", err.Error())
		return consoleRedisHealth{Status: "UNAVAILABLE"}
	}
	status := "HEALTHY"
	if state.CircuitOpen {
		status = "CIRCUIT_OPEN"
		if state.SimulatedOutage {
			status = "SIMULATED_OUTAGE"
		}
	}
	return consoleRedisHealth{
		Status: status, Available: state.Available, CircuitOpen: state.CircuitOpen,
		SimulatedOutage: state.SimulatedOutage,
		LatencyMS:       float64(state.Latency.Microseconds()) / 1000, FencingToken: state.FencingToken,
	}
}

func (s *Server) consoleEvents(c *gin.Context) {
	if s.database == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "database is not configured"})
		return
	}
	status := strings.ToLower(strings.TrimSpace(c.Query("status")))
	switch status {
	case "", "all", "completed", "processing", "failed", "duplicate_blocked", "hash_mismatch":
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "unsupported event status"})
		return
	}
	if len(c.Query("q")) > 160 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "search query is too long"})
		return
	}
	if status == "duplicate_blocked" || status == "hash_mismatch" {
		c.JSON(http.StatusOK, []consoleEventRow{})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	rows, err := s.database.Query(ctx, `
		SELECT pe.event_id,
		       COALESCE(pe.response_payload->>'payment_id', ''),
		       COALESCE(o.order_id::text, ''),
		       COALESCE(o.amount_paise, 0),
		       COALESCE(o.currency, ''),
		       pe.status,
		       pe.fencing_token,
		       pe.payload_hash,
		       pe.created_at
		FROM processed_events pe
		LEFT JOIN orders o ON o.payment_id = pe.response_payload->>'payment_id'
		WHERE ($1 = '' OR lower(pe.status) = $1)
		  AND ($2 = '' OR pe.event_id ILIKE '%' || $2 || '%'
		       OR COALESCE(pe.response_payload->>'payment_id', '') ILIKE '%' || $2 || '%'
		       OR COALESCE(o.order_id::text, '') ILIKE '%' || $2 || '%'
		       OR pe.payload_hash ILIKE '%' || $2 || '%')
		ORDER BY pe.created_at DESC
		LIMIT 100`, statusValue(status), strings.TrimSpace(c.Query("q")))
	if err != nil {
		s.adminError(c, "could not query console events", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not query event ledger"})
		return
	}
	defer rows.Close()
	events := make([]consoleEventRow, 0)
	for rows.Next() {
		var event consoleEventRow
		if err := rows.Scan(&event.EventID, &event.PaymentID, &event.OrderID, &event.AmountPaise,
			&event.Currency, &event.Status, &event.FencingToken, &event.PayloadHash, &event.CreatedAt); err != nil {
			s.adminError(c, "could not scan console event", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not read event ledger"})
			return
		}
		event.LockLayer = "PG_ACID_FALLBACK"
		if event.FencingToken > 0 {
			event.LockLayer = "REDIS_NX"
		}
		payload := shared.PaymentEvent{
			EventID: event.EventID, PaymentID: event.PaymentID, Amount: event.AmountPaise,
			Currency: event.Currency, Status: event.Status,
		}
		rawPayload, err := json.Marshal(payload)
		if err != nil {
			s.adminError(c, "could not encode console event payload", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not encode event payload"})
			return
		}
		canonical, err := shared.CanonicalJSON(payload)
		if err != nil {
			s.adminError(c, "could not encode canonical console event", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not encode event fingerprint"})
			return
		}
		event.Payload = rawPayload
		event.CanonicalJSON = string(canonical)
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		s.adminError(c, "could not finish console event query", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not read event ledger"})
		return
	}
	c.JSON(http.StatusOK, events)
}

func statusValue(status string) string {
	if status == "all" {
		return ""
	}
	return status
}

func (s *Server) consoleOrders(c *gin.Context) {
	if s.database == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "database is not configured"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	orders := make([]orderRow, 0)
	err := scanRows(ctx, s.database, `
		SELECT order_id::text, payment_id, amount_paise, currency, status, last_fencing_token, created_at
		FROM orders ORDER BY created_at DESC LIMIT 100`,
		func(rows pgx.Rows) error {
			var row orderRow
			if err := rows.Scan(&row.OrderID, &row.PaymentID, &row.AmountPaise, &row.Currency,
				&row.Status, &row.LastFencingToken, &row.CreatedAt); err != nil {
				return err
			}
			orders = append(orders, row)
			return nil
		})
	if err != nil {
		s.adminError(c, "could not query console orders", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not query orders"})
		return
	}
	c.JSON(http.StatusOK, orders)
}

func (s *Server) consoleOutbox(c *gin.Context) {
	if s.database == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "database is not configured"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	outbox := make([]outboxEventRow, 0)
	err := scanRows(ctx, s.database, `
		SELECT id::text, aggregate_id, event_type, payload, published, created_at
		FROM outbox_events ORDER BY created_at DESC LIMIT 100`,
		func(rows pgx.Rows) error {
			var row outboxEventRow
			var payload []byte
			if err := rows.Scan(&row.ID, &row.AggregateID, &row.EventType, &payload,
				&row.Published, &row.CreatedAt); err != nil {
				return err
			}
			row.Payload = payload
			outbox = append(outbox, row)
			return nil
		})
	if err != nil {
		s.adminError(c, "could not query console outbox", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not query outbox"})
		return
	}
	c.JSON(http.StatusOK, outbox)
}

func (s *Server) consoleRedisLocks(c *gin.Context) {
	if s.idempotency == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "redis is not configured"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 500*time.Millisecond)
	defer cancel()
	health, err := s.idempotency.Health(ctx)
	if err != nil {
		s.adminError(c, "could not inspect redis locks", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "redis lock state unavailable"})
		return
	}
	result := consoleRedisLocksResponse{
		Available: health.Available, CircuitOpen: health.CircuitOpen,
		SimulatedOutage: health.SimulatedOutage, FencingToken: health.FencingToken,
		Locks: make([]consoleRedisLockRow, 0),
	}
	if health.CircuitOpen {
		c.JSON(http.StatusOK, result)
		return
	}
	locks, circuitOpen, err := s.idempotency.Locks(ctx, 100)
	if err != nil {
		s.adminError(c, "could not scan redis locks", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "redis lock state unavailable"})
		return
	}
	result.CircuitOpen = circuitOpen
	for _, lock := range locks {
		result.Locks = append(result.Locks, consoleRedisLockRow{
			EventID: lock.EventID, Status: lock.Status, PayloadHash: lock.PayloadHash,
			FencingToken: lock.FencingToken, TTLMS: lock.TTL.Milliseconds(),
		})
	}
	c.JSON(http.StatusOK, result)
}

func (s *Server) consoleWorkbenchPreview(c *gin.Context) {
	_, event, err := s.readWorkbenchRequest(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	canonical, err := shared.CanonicalJSON(event)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	body, err := json.Marshal(event)
	if err != nil {
		s.adminError(c, "could not encode workbench preview", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not encode workbench payload"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"event_id": event.EventID, "payment_id": event.PaymentID,
		"signature": shared.SignHMAC(s.secret, body), "canonical_json": string(canonical),
	})
}

func (s *Server) consoleWorkbenchFire(c *gin.Context) {
	request, event, err := s.readWorkbenchRequest(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if s.webhookIngestURL == "" {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "webhook ingest URL is not configured"})
		return
	}
	count := request.Count
	switch request.Mode {
	case "single":
		count = 1
	case "burst":
		if count == 0 {
			count = 50
		}
	case "tamper":
		count = 1
		event.Amount = 999900
	case "bad_hmac":
		count = 1
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "unsupported workbench mode"})
		return
	}
	if count < 1 || count > 500 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "count must be between 1 and 500"})
		return
	}
	canonical, err := shared.CanonicalJSON(event)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	body, err := json.Marshal(event)
	if err != nil {
		s.adminError(c, "could not encode workbench event", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not encode workbench event"})
		return
	}
	signature := shared.SignHMAC(s.secret, body)
	if request.Mode == "bad_hmac" {
		signature += "00"
	}
	lockLayer := "REDIS_NX"
	if s.idempotency == nil {
		lockLayer = "PG_ACID_FALLBACK"
	} else if health, healthErr := s.idempotency.Health(c.Request.Context()); healthErr != nil ||
		health.CircuitOpen || !health.Available {
		lockLayer = "PG_ACID_FALLBACK"
	}

	results := make(chan workbenchResult, count)
	start := make(chan struct{})
	var group sync.WaitGroup
	started := time.Now()
	for range count {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			req, err := http.NewRequestWithContext(c.Request.Context(), http.MethodPost,
				s.webhookIngestURL, bytes.NewReader(body))
			if err != nil {
				results <- workbenchResult{err: err}
				return
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Webhook-Signature", signature)
			response, err := s.httpClient.Do(req)
			if err != nil {
				results <- workbenchResult{err: err}
				return
			}
			_, readErr := io.Copy(io.Discard, response.Body)
			closeErr := response.Body.Close()
			if readErr != nil {
				results <- workbenchResult{status: response.StatusCode, err: readErr}
				return
			}
			if closeErr != nil {
				results <- workbenchResult{status: response.StatusCode, err: closeErr}
				return
			}
			results <- workbenchResult{status: response.StatusCode}
		}()
	}
	close(start)
	group.Wait()
	close(results)

	result := workbenchFireResponse{
		Mode: request.Mode, EventID: event.EventID, PaymentID: event.PaymentID,
		Requests: count, StatusCounts: make(map[string]int), LatencyMS: float64(time.Since(started).Microseconds()) / 1000,
		KafkaPartitionKey: event.PaymentID, LockLayer: lockLayer,
		Signature: signature, CanonicalJSON: string(canonical),
	}
	for item := range results {
		if item.err != nil {
			result.TransportErrors++
			result.Rejected++
			result.StatusCounts["transport_error"]++
			continue
		}
		result.StatusCounts[strconv.Itoa(item.status)]++
		if item.status == http.StatusAccepted {
			result.Accepted++
		} else {
			result.Rejected++
		}
	}
	c.JSON(http.StatusOK, result)
}

func (s *Server) readWorkbenchRequest(c *gin.Context) (workbenchRequest, shared.PaymentEvent, error) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 16<<10)
	var request workbenchRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		return request, shared.PaymentEvent{}, errors.New("invalid workbench request")
	}
	var payload workbenchPayload
	if len(request.Payload) == 0 || json.Unmarshal(request.Payload, &payload) != nil {
		return request, shared.PaymentEvent{}, errors.New("payload must be a JSON object")
	}
	event := shared.PaymentEvent{
		EventID: payload.EventID, PaymentID: payload.PaymentID, Amount: payload.AmountPaise,
		Currency: payload.Currency, Status: payload.Status, Metadata: payload.Metadata,
	}
	if event.Currency == "" {
		event.Currency = "INR"
	}
	if event.Status == "" {
		event.Status = "CAPTURED"
	}
	if _, err := shared.CanonicalJSON(event); err != nil {
		return request, shared.PaymentEvent{}, err
	}
	return request, event, nil
}

func (s *Server) consoleRedisToggle(c *gin.Context) {
	if s.idempotency == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "redis is not configured"})
		return
	}
	var request struct {
		Offline bool `json:"offline"`
	}
	if err := c.ShouldBindJSON(&request); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid redis chaos request"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 500*time.Millisecond)
	defer cancel()
	if err := s.idempotency.SetSimulatedOutage(ctx, request.Offline); err != nil {
		s.adminError(c, "could not toggle redis simulation", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "redis simulation state could not be changed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"offline": request.Offline})
}
