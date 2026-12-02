package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/shared"
	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/worker"
)

func main() {
	config := shared.LoadConfig()
	logger := shared.NewLogger("worker")
	if config.DatabaseURL == "" {
		logger.Error("DATABASE_URL must be configured", "event_id", "", "worker_id", config.WorkerID, "fencing_token", int64(0))
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := shared.OpenPostgres(ctx, config.DatabaseURL)
	if err != nil {
		logger.Error("could not connect to postgres", "event_id", "", "worker_id", config.WorkerID,
			"fencing_token", int64(0), "error", err.Error())
		os.Exit(1)
	}
	defer pool.Close()
	idem := shared.NewIdempotencyManager(config.RedisAddr, config.RedisPassword, config.RedisTimeout)
	defer idem.Close()

	registry := prometheus.NewRegistry()
	metrics := shared.NewMetrics(registry)
	workerID := config.WorkerID
	if workerID == "" || workerID == "worker-local" {
		if hostname, err := os.Hostname(); err == nil {
			workerID = hostname
		}
	}
	processor := worker.NewProcessor(pool, idem, metrics, logger, workerID,
		config.ChaosDelay, config.ChaosCrashAfterLock)
	consumer := worker.NewConsumer(config.KafkaBrokers, config.KafkaTopic,
		config.ConsumerGroup, workerID, processor, logger)
	defer consumer.Close()

	metricsServer := &http.Server{
		Addr:              ":8081",
		Handler:           promhttp.HandlerFor(registry, promhttp.HandlerOpts{}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("worker metrics server starting", "event_id", "", "worker_id", workerID,
			"fencing_token", int64(0), "address", ":8081")
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("worker metrics server failed", "event_id", "", "worker_id", workerID,
				"fencing_token", int64(0), "error", err.Error())
			stop()
		}
	}()
	logger.Info("kafka consumer starting", "event_id", "", "worker_id", workerID, "fencing_token", int64(0))
	if err := consumer.Run(ctx); err != nil {
		logger.Error("kafka consumer stopped", "event_id", "", "worker_id", workerID,
			"fencing_token", int64(0), "error", err.Error())
		os.Exit(1)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		logger.Log(shutdownCtx, slog.LevelWarn, "worker metrics server shutdown failed",
			"event_id", "", "worker_id", workerID, "fencing_token", int64(0), "error", err.Error())
	}
}
