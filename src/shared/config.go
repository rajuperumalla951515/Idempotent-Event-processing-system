package shared

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr            string
	DatabaseURL         string
	RedisAddr           string
	RedisPassword       string
	RedisTimeout        time.Duration
	KafkaBrokers        []string
	KafkaTopic          string
	WebhookSecret       string
	DemoAdminToken      string
	DashboardOrigin     string
	PrometheusURL       string
	WebhookIngestURL    string
	ConsumerGroup       string
	WorkerID            string
	ChaosDelay          time.Duration
	ChaosCrashAfterLock bool
}

func LoadConfig() Config {
	timeout, err := time.ParseDuration(env("REDIS_TIMEOUT", "150ms"))
	if err != nil || timeout <= 0 || timeout > 150*time.Millisecond {
		timeout = 150 * time.Millisecond
	}
	delayMS, _ := strconv.Atoi(env("CHAOS_DELAY_MS", "0"))
	return Config{
		HTTPAddr:            env("HTTP_ADDR", ":8080"),
		DatabaseURL:         os.Getenv("DATABASE_URL"),
		RedisAddr:           env("REDIS_ADDR", "localhost:6379"),
		RedisPassword:       os.Getenv("REDIS_PASSWORD"),
		RedisTimeout:        timeout,
		KafkaBrokers:        splitCSV(env("KAFKA_BROKERS", "localhost:9092")),
		KafkaTopic:          env("KAFKA_TOPIC", "payment-webhooks"),
		WebhookSecret:       os.Getenv("WEBHOOK_SECRET"),
		DemoAdminToken:      os.Getenv("DEMO_ADMIN_TOKEN"),
		DashboardOrigin:     env("DASHBOARD_ORIGIN", "http://localhost:3001"),
		PrometheusURL:       env("PROMETHEUS_URL", "http://localhost:9090"),
		WebhookIngestURL:    env("WEBHOOK_INGEST_URL", "http://127.0.0.1:8080/webhooks/payment"),
		ConsumerGroup:       env("CONSUMER_GROUP", "payment-workers"),
		WorkerID:            env("WORKER_ID", "worker-local"),
		ChaosDelay:          time.Duration(delayMS) * time.Millisecond,
		ChaosCrashAfterLock: strings.EqualFold(os.Getenv("CHAOS_CRASH_AFTER_LOCK"), "true"),
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}
