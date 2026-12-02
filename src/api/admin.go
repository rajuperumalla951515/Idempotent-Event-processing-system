package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"

	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/shared"
)

type stateResponse struct {
	Orders          []orderRow          `json:"orders"`
	ProcessedEvents []processedEventRow `json:"processed_events"`
	OutboxEvents    []outboxEventRow    `json:"outbox_events"`
}

type orderRow struct {
	OrderID          string    `json:"order_id"`
	PaymentID        string    `json:"payment_id"`
	AmountPaise      int64     `json:"amount_paise"`
	Currency         string    `json:"currency"`
	Status           string    `json:"status"`
	LastFencingToken int64     `json:"last_fencing_token"`
	CreatedAt        time.Time `json:"created_at"`
}

type processedEventRow struct {
	EventID      string    `json:"event_id"`
	PayloadHash  string    `json:"payload_hash"`
	FencingToken int64     `json:"fencing_token"`
	Status       string    `json:"status"`
	CreatedAt    time.Time `json:"created_at"`
}

type outboxEventRow struct {
	ID          string          `json:"id"`
	AggregateID string          `json:"aggregate_id"`
	EventType   string          `json:"event_type"`
	Payload     json.RawMessage `json:"payload"`
	Published   bool            `json:"published"`
	CreatedAt   time.Time       `json:"created_at"`
}

type demoTriggerRequest struct {
	Scenario    string `json:"scenario"`
	Count       int    `json:"count"`
	EventID     string `json:"event_id"`
	PaymentID   string `json:"payment_id"`
	AmountPaise int64  `json:"amount_paise"`
}

type demoTriggerResponse struct {
	Scenario     string         `json:"scenario"`
	EventID      string         `json:"event_id"`
	PaymentID    string         `json:"payment_id"`
	Requests     int            `json:"requests"`
	Accepted     int            `json:"accepted"`
	Rejected     int            `json:"rejected"`
	Errors       int            `json:"transport_errors"`
	StatusCounts map[string]int `json:"status_counts"`
}

type demoRequestResult struct {
	status int
	err    error
}

func (s *Server) state(c *gin.Context) {
	if s.database == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "database is not configured"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()

	result := stateResponse{
		Orders:          make([]orderRow, 0),
		ProcessedEvents: make([]processedEventRow, 0),
		OutboxEvents:    make([]outboxEventRow, 0),
	}
	err := scanRows(ctx, s.database, `
		SELECT order_id::text, payment_id, amount_paise, currency, status, last_fencing_token, created_at
		FROM orders ORDER BY created_at DESC LIMIT 20`,
		func(rows pgx.Rows) error {
			var row orderRow
			if err := rows.Scan(&row.OrderID, &row.PaymentID, &row.AmountPaise, &row.Currency,
				&row.Status, &row.LastFencingToken, &row.CreatedAt); err != nil {
				return err
			}
			result.Orders = append(result.Orders, row)
			return nil
		})
	if err != nil {
		s.adminError(c, "could not query orders", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not read database state"})
		return
	}
	err = scanRows(ctx, s.database, `
		SELECT event_id, payload_hash, fencing_token, status, created_at
		FROM processed_events ORDER BY created_at DESC LIMIT 20`,
		func(rows pgx.Rows) error {
			var row processedEventRow
			if err := rows.Scan(&row.EventID, &row.PayloadHash, &row.FencingToken, &row.Status,
				&row.CreatedAt); err != nil {
				return err
			}
			result.ProcessedEvents = append(result.ProcessedEvents, row)
			return nil
		})
	if err != nil {
		s.adminError(c, "could not query processed events", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not read database state"})
		return
	}
	err = scanRows(ctx, s.database, `
		SELECT id::text, aggregate_id, event_type, payload, published, created_at
		FROM outbox_events ORDER BY created_at DESC LIMIT 20`,
		func(rows pgx.Rows) error {
			var row outboxEventRow
			var payload []byte
			if err := rows.Scan(&row.ID, &row.AggregateID, &row.EventType, &payload,
				&row.Published, &row.CreatedAt); err != nil {
				return err
			}
			row.Payload = json.RawMessage(payload)
			result.OutboxEvents = append(result.OutboxEvents, row)
			return nil
		})
	if err != nil {
		s.adminError(c, "could not query outbox events", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not read database state"})
		return
	}
	c.JSON(http.StatusOK, result)
}

func scanRows(ctx context.Context, database interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, query string, scan func(pgx.Rows) error) error {
	rows, err := database.Query(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *Server) triggerDemo(c *gin.Context) {
	var request demoTriggerRequest
	var err error
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 16<<10)
	if err := c.ShouldBindJSON(&request); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid demo request"})
		return
	}
	if request.AmountPaise < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "amount_paise must not be negative"})
		return
	}
	if request.AmountPaise == 0 {
		request.AmountPaise = 50000
	}
	if request.PaymentID == "" {
		request.PaymentID, err = randomID("demo-payment")
		if err != nil {
			s.adminError(c, "could not generate demo payment ID", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not create demo event"})
			return
		}
	}
	if request.EventID == "" {
		if request.Scenario == "payload_drift" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "event_id is required for payload_drift"})
			return
		}
		request.EventID, err = randomID("demo-event")
		if err != nil {
			s.adminError(c, "could not generate demo event ID", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not create demo event"})
			return
		}
	}

	count := request.Count
	switch request.Scenario {
	case "single":
		count = 1
	case "duplicate_burst":
		if count == 0 {
			count = 50
		}
	case "payload_drift":
		if count == 0 {
			count = 1
		}
		if request.AmountPaise == 50000 {
			request.AmountPaise = 500000
		}
	case "tampered_signature":
		count = 1
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "unsupported scenario"})
		return
	}
	if count < 1 || count > 500 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "count must be between 1 and 500"})
		return
	}
	if s.webhookIngestURL == "" {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "webhook ingest URL is not configured"})
		return
	}

	event := shared.PaymentEvent{
		EventID: request.EventID, PaymentID: request.PaymentID, Amount: request.AmountPaise,
		Currency: "INR", Status: "CAPTURED", Metadata: json.RawMessage(`{"source":"admin-dashboard"}`),
	}
	body, err := json.Marshal(event)
	if err != nil {
		s.adminError(c, "could not encode demo event", err)
		return
	}
	signature := shared.SignHMAC(s.secret, body)
	if request.Scenario == "tampered_signature" {
		signature += "00"
	}

	results := make(chan demoRequestResult, count)
	start := make(chan struct{})
	var wait sync.WaitGroup
	for range count {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			req, err := http.NewRequestWithContext(c.Request.Context(), http.MethodPost,
				s.webhookIngestURL, bytes.NewReader(body))
			if err != nil {
				results <- demoRequestResult{err: err}
				return
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Webhook-Signature", signature)
			response, err := s.httpClient.Do(req)
			if err != nil {
				results <- demoRequestResult{err: err}
				return
			}
			_, readErr := io.Copy(io.Discard, response.Body)
			closeErr := response.Body.Close()
			if readErr != nil {
				results <- demoRequestResult{status: response.StatusCode, err: readErr}
				return
			}
			if closeErr != nil {
				results <- demoRequestResult{status: response.StatusCode, err: closeErr}
				return
			}
			results <- demoRequestResult{status: response.StatusCode}
		}()
	}
	close(start)
	wait.Wait()
	close(results)

	result := demoTriggerResponse{
		Scenario: request.Scenario, EventID: event.EventID, PaymentID: event.PaymentID,
		Requests: count, StatusCounts: make(map[string]int),
	}
	for item := range results {
		if item.err != nil {
			result.StatusCounts["transport_error"]++
			result.Errors++
			result.Rejected++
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

func (s *Server) toggleRedisOutage(c *gin.Context) {
	if s.idempotency == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "redis is not configured"})
		return
	}
	var request struct {
		SimulateOutage bool `json:"simulate_outage"`
	}
	if err := c.ShouldBindJSON(&request); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid redis toggle request"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 500*time.Millisecond)
	defer cancel()
	if err := s.idempotency.SetSimulatedOutage(ctx, request.SimulateOutage); err != nil {
		s.adminError(c, "could not change redis outage simulation", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "redis outage state could not be changed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"simulate_outage": request.SimulateOutage})
}

type metricsSummaryResponse struct {
	WebhooksReceived        float64 `json:"webhooks_received_total"`
	DuplicatesBlocked       float64 `json:"idempotency_duplicates_blocked_total"`
	PayloadMismatches       float64 `json:"idempotency_payload_mismatch_total"`
	RedisFallbackExecutions float64 `json:"redis_fallback_executions_total"`
	RedisAvailable          bool    `json:"redis_available"`
	SimulatedOutage         bool    `json:"simulate_outage"`
	RedisStatusError        bool    `json:"redis_status_error"`
}

func (s *Server) metricsSummary(c *gin.Context) {
	if s.prometheusURL == "" {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "prometheus URL is not configured"})
		return
	}
	queries := []struct {
		name  string
		query string
	}{
		{"webhooks_received_total", "sum(webhooks_received_total)"},
		{"idempotency_duplicates_blocked_total", "sum(idempotency_duplicates_blocked_total)"},
		{"idempotency_payload_mismatch_total", "sum(idempotency_payload_mismatch_total)"},
		{"redis_fallback_executions_total", "sum(redis_fallback_executions_total)"},
	}
	type queryResult struct {
		name  string
		value float64
		err   error
	}
	results := make(chan queryResult, len(queries))
	var wait sync.WaitGroup
	for _, query := range queries {
		wait.Add(1)
		go func(query struct {
			name  string
			query string
		}) {
			defer wait.Done()
			value, err := s.queryPrometheus(c.Request.Context(), query.query)
			results <- queryResult{name: query.name, value: value, err: err}
		}(query)
	}
	wait.Wait()
	close(results)

	var summary metricsSummaryResponse
	for result := range results {
		if result.err != nil {
			s.adminError(c, "could not read Prometheus metrics", result.err)
			c.JSON(http.StatusBadGateway, gin.H{"error": "metrics service unavailable"})
			return
		}
		switch result.name {
		case "webhooks_received_total":
			summary.WebhooksReceived = result.value
		case "idempotency_duplicates_blocked_total":
			summary.DuplicatesBlocked = result.value
		case "idempotency_payload_mismatch_total":
			summary.PayloadMismatches = result.value
		case "redis_fallback_executions_total":
			summary.RedisFallbackExecutions = result.value
		}
	}
	if s.idempotency != nil {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 500*time.Millisecond)
		simulatedOutage, err := s.idempotency.SimulatedOutage(ctx)
		cancel()
		if err == nil {
			summary.RedisAvailable = true
			summary.SimulatedOutage = simulatedOutage
		} else {
			s.adminError(c, "could not read redis status", err)
			summary.RedisStatusError = true
		}
	}
	c.JSON(http.StatusOK, summary)
}

func (s *Server) queryPrometheus(ctx context.Context, expression string) (float64, error) {
	queryURL, err := url.Parse(strings.TrimRight(s.prometheusURL, "/") + "/api/v1/query")
	if err != nil {
		return 0, fmt.Errorf("parse Prometheus URL: %w", err)
	}
	values := queryURL.Query()
	values.Set("query", expression)
	queryURL.RawQuery = values.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, queryURL.String(), nil)
	if err != nil {
		return 0, fmt.Errorf("create Prometheus request: %w", err)
	}
	response, err := s.httpClient.Do(request)
	if err != nil {
		return 0, fmt.Errorf("query Prometheus: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("Prometheus returned HTTP %d", response.StatusCode)
	}
	var payload struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			Result []struct {
				Value []json.RawMessage `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&payload); err != nil {
		return 0, fmt.Errorf("decode Prometheus response: %w", err)
	}
	if payload.Status != "success" {
		return 0, fmt.Errorf("Prometheus query failed: %s", payload.Error)
	}
	if len(payload.Data.Result) == 0 || len(payload.Data.Result[0].Value) < 2 {
		return 0, nil
	}
	var valueText string
	if err := json.Unmarshal(payload.Data.Result[0].Value[1], &valueText); err != nil {
		return 0, fmt.Errorf("decode Prometheus metric value: %w", err)
	}
	value, err := strconv.ParseFloat(valueText, 64)
	if err != nil {
		return 0, fmt.Errorf("parse Prometheus metric value: %w", err)
	}
	return value, nil
}

func (s *Server) adminError(c *gin.Context, message string, err error) {
	s.log(slog.LevelError, message, "", 0, "error", err.Error())
}

func randomID(prefix string) (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", fmt.Errorf("generate random identifier: %w", err)
	}
	return prefix + "-" + hex.EncodeToString(value[:]), nil
}
