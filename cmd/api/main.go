package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/api"
	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/shared"
)

func main() {
	config := shared.LoadConfig()
	logger := shared.NewLogger("api")
	if config.WebhookSecret == "" || config.DemoAdminToken == "" || config.DatabaseURL == "" {
		logger.Error("WEBHOOK_SECRET, DEMO_ADMIN_TOKEN, and DATABASE_URL must be configured",
			"event_id", "", "worker_id", "api", "fencing_token", int64(0))
		os.Exit(1)
	}
	startupCtx, startupCancel := context.WithTimeout(context.Background(), 5*time.Second)
	pool, err := shared.OpenPostgres(startupCtx, config.DatabaseURL)
	startupCancel()
	if err != nil {
		logger.Error("database connection failed", "event_id", "", "worker_id", "api",
			"fencing_token", int64(0), "error", err.Error())
		os.Exit(1)
	}
	defer pool.Close()
	idempotency := shared.NewIdempotencyManager(config.RedisAddr, config.RedisPassword, config.RedisTimeout)
	defer idempotency.Close()

	metrics, registry := api.NewMetrics()
	writer := &kafka.Writer{
		Addr:         kafka.TCP(config.KafkaBrokers...),
		Topic:        config.KafkaTopic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async:        false,
	}
	defer writer.Close()
	handler := api.NewServer(api.ServerOptions{
		Secret: config.WebhookSecret, Writer: writer, Metrics: metrics, Registry: registry,
		Logger: logger, AdminToken: config.DemoAdminToken, DashboardOrigin: config.DashboardOrigin,
		PrometheusURL: config.PrometheusURL, WebhookIngestURL: config.WebhookIngestURL,
		Database: pool, Idempotency: idempotency, KafkaBrokers: config.KafkaBrokers,
	}).Handler()

	server := &http.Server{
		Addr:              config.HTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("http server starting", "event_id", "", "worker_id", "api",
			"fencing_token", int64(0), "address", config.HTTPAddr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "event_id", "", "worker_id", "api",
				"fencing_token", int64(0), "error", err.Error())
			os.Exit(1)
		}
	}()
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-signalCtx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown failed", "event_id", "", "worker_id", "api",
			"fencing_token", int64(0), "error", err.Error())
	}
}
