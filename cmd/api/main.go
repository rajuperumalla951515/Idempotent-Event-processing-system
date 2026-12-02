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
	if config.WebhookSecret == "" {
		logger.Error("WEBHOOK_SECRET must be configured", "event_id", "", "worker_id", "api", "fencing_token", int64(0))
		os.Exit(1)
	}
	metrics, registry := api.NewMetrics()
	writer := &kafka.Writer{
		Addr:         kafka.TCP(config.KafkaBrokers...),
		Topic:        config.KafkaTopic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async:        false,
	}
	defer writer.Close()

	server := &http.Server{
		Addr:              config.HTTPAddr,
		Handler:           api.NewServer(config.WebhookSecret, writer, metrics, registry, logger).Handler(),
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
