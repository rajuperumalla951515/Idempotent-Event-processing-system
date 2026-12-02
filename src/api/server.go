package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"

	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/shared"
)

type Server struct {
	secret           string
	writer           *kafka.Writer
	metrics          *shared.Metrics
	registry         prometheus.Gatherer
	logger           *slog.Logger
	adminToken       string
	dashboardOrigin  string
	prometheusURL    string
	webhookIngestURL string
	database         *pgxpool.Pool
	idempotency      *shared.IdempotencyManager
	kafkaBrokers     []string
	httpClient       *http.Client
}

type ServerOptions struct {
	Secret           string
	Writer           *kafka.Writer
	Metrics          *shared.Metrics
	Registry         prometheus.Gatherer
	Logger           *slog.Logger
	AdminToken       string
	DashboardOrigin  string
	PrometheusURL    string
	WebhookIngestURL string
	Database         *pgxpool.Pool
	Idempotency      *shared.IdempotencyManager
	KafkaBrokers     []string
}

func NewServer(options ServerOptions) *Server {
	return &Server{
		secret: options.Secret, writer: options.Writer, metrics: options.Metrics,
		registry: options.Registry, logger: options.Logger,
		adminToken: options.AdminToken, dashboardOrigin: options.DashboardOrigin,
		prometheusURL: options.PrometheusURL, webhookIngestURL: options.WebhookIngestURL,
		database: options.Database, idempotency: options.Idempotency, kafkaBrokers: options.KafkaBrokers,
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}
}

func (s *Server) Handler() http.Handler {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery(), s.cors())
	router.GET("/metrics", gin.WrapH(promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{})))
	router.POST("/webhooks/payment", s.ingest)
	router.GET("/api/state", s.adminRequired(), s.state)
	router.POST("/api/demo/trigger", s.adminRequired(), s.triggerDemo)
	router.POST("/api/demo/redis-toggle", s.adminRequired(), s.toggleRedisOutage)
	router.GET("/api/metrics-summary", s.adminRequired(), s.metricsSummary)
	router.GET("/api/console/overview", s.adminRequired(), s.consoleOverview)
	router.GET("/api/console/events", s.adminRequired(), s.consoleEvents)
	router.GET("/api/console/orders", s.adminRequired(), s.consoleOrders)
	router.GET("/api/console/outbox", s.adminRequired(), s.consoleOutbox)
	router.GET("/api/console/redis-locks", s.adminRequired(), s.consoleRedisLocks)
	router.POST("/api/console/workbench/preview", s.adminRequired(), s.consoleWorkbenchPreview)
	router.POST("/api/console/workbench/fire", s.adminRequired(), s.consoleWorkbenchFire)
	router.POST("/api/console/chaos/redis", s.adminRequired(), s.consoleRedisToggle)
	return router
}

func (s *Server) cors() gin.HandlerFunc {
	return func(c *gin.Context) {
		origin := c.GetHeader("Origin")
		if origin != "" && origin != s.dashboardOrigin {
			if c.Request.Method == http.MethodOptions {
				c.AbortWithStatus(http.StatusForbidden)
				return
			}
			c.Next()
			return
		}
		if origin != "" {
			c.Header("Access-Control-Allow-Origin", s.dashboardOrigin)
			c.Header("Vary", "Origin")
			c.Header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			c.Header("Access-Control-Allow-Headers", "Content-Type, X-Admin-Token")
		}
		if c.Request.Method == http.MethodOptions {
			c.AbortWithStatus(http.StatusNoContent)
			return
		}
		c.Next()
	}
}

func (s *Server) adminRequired() gin.HandlerFunc {
	return func(c *gin.Context) {
		provided := c.GetHeader("X-Admin-Token")
		if s.adminToken == "" || len(provided) != len(s.adminToken) ||
			subtle.ConstantTimeCompare([]byte(provided), []byte(s.adminToken)) != 1 {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
			return
		}
		c.Next()
	}
}

func (s *Server) ingest(c *gin.Context) {
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid or oversized request body"})
		return
	}
	if !shared.VerifyHMAC(s.secret, body, c.GetHeader("X-Webhook-Signature")) {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid webhook signature"})
		return
	}
	var event shared.PaymentEvent
	if err := json.Unmarshal(body, &event); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON payload"})
		return
	}
	payloadHash, err := shared.CanonicalHash(event)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	message, err := json.Marshal(shared.Envelope{Event: event, PayloadHash: payloadHash})
	if err != nil {
		s.log(slog.LevelError, "could not encode webhook event", event.EventID, 0, "error", err.Error())
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not accept event"})
		return
	}
	writeCtx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	err = s.writer.WriteMessages(writeCtx, kafka.Message{
		Key: []byte(event.PaymentID), Value: message,
		Time: time.Now().UTC(),
	})
	if err != nil {
		s.log(slog.LevelError, "could not publish webhook event", event.EventID, 0, "error", err.Error())
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "event queue unavailable"})
		return
	}
	s.metrics.WebhooksReceived.Inc()
	c.JSON(http.StatusAccepted, gin.H{"accepted": true, "event_id": event.EventID})
}

func (s *Server) log(level slog.Level, message, eventID string, token int64, args ...any) {
	shared.EventLog(s.logger, level, message, eventID, "api", token, args...)
}

func NewMetrics() (*shared.Metrics, *prometheus.Registry) {
	registry := prometheus.NewRegistry()
	return shared.NewMetrics(registry), registry
}
