package shared

import "github.com/prometheus/client_golang/prometheus"

type Metrics struct {
	WebhooksReceived        prometheus.Counter
	DuplicatesBlocked       prometheus.Counter
	PayloadMismatch         prometheus.Counter
	RedisLockContention     prometheus.Counter
	RedisFallbackExecutions prometheus.Counter
	ProcessingDuration      prometheus.Histogram
}

func NewMetrics(registerer prometheus.Registerer) *Metrics {
	m := &Metrics{
		WebhooksReceived: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "webhooks_received_total", Help: "Webhook requests accepted by the API.",
		}),
		DuplicatesBlocked: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "idempotency_duplicates_blocked_total", Help: "Duplicate events suppressed by idempotency checks.",
		}),
		PayloadMismatch: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "idempotency_payload_mismatch_total", Help: "Event identifiers reused with different critical payloads.",
		}),
		RedisLockContention: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "redis_lock_contention_total", Help: "Redis idempotency lock acquisition conflicts.",
		}),
		RedisFallbackExecutions: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "redis_fallback_executions_total", Help: "Events processed without Redis coordination.",
		}),
		ProcessingDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "event_processing_duration_seconds", Help: "Time spent processing payment events.",
			Buckets: prometheus.DefBuckets,
		}),
	}
	registerer.MustRegister(m.WebhooksReceived, m.DuplicatesBlocked, m.PayloadMismatch,
		m.RedisLockContention, m.RedisFallbackExecutions, m.ProcessingDuration)
	return m
}
