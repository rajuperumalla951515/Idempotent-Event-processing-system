package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"

	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/shared"
)

type Server struct {
	secret   string
	writer   *kafka.Writer
	metrics  *shared.Metrics
	registry prometheus.Gatherer
	logger   *slog.Logger
}

func NewServer(secret string, writer *kafka.Writer, metrics *shared.Metrics,
	registry prometheus.Gatherer, logger *slog.Logger) *Server {
	return &Server{secret: secret, writer: writer, metrics: metrics, registry: registry, logger: logger}
}

func (s *Server) Handler() http.Handler {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())
	router.GET("/metrics", gin.WrapH(promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{})))
	router.POST("/webhooks/payment", s.ingest)
	return router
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
