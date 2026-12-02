export type ConsoleMetricSummary = {
  webhooks_received_total: number;
  webhooks_per_second: number;
  idempotency_duplicates_blocked_total: number;
  deduplication_efficiency: number;
  idempotency_payload_mismatch_total: number;
  redis_fallback_executions_total: number;
};

export type HealthCheck = {
  status: string;
  latency_ms: number;
};

export type RedisHealth = {
  status: string;
  available: boolean;
  circuit_open: boolean;
  simulated_outage: boolean;
  latency_ms: number;
  fencing_token: number;
};

export type ConsoleOverview = {
  metrics: ConsoleMetricSummary;
  kafka: HealthCheck;
  redis: RedisHealth;
  postgres: HealthCheck;
  worker_replicas: number;
  go_runtime: string;
  prometheus_url: string;
};

export type ConsoleEvent = {
  event_id: string;
  payment_id: string;
  order_id: string;
  amount_paise: number;
  currency: string;
  status: string;
  fencing_token: number;
  payload_hash: string;
  lock_layer: "REDIS_NX" | "PG_ACID_FALLBACK";
  created_at: string;
  payload: Record<string, unknown>;
  canonical_json: string;
};

export type Order = {
  order_id: string;
  payment_id: string;
  amount_paise: number;
  currency: string;
  status: string;
  last_fencing_token: number;
  created_at: string;
};

export type OutboxEvent = {
  id: string;
  aggregate_id: string;
  event_type: string;
  payload: Record<string, unknown>;
  published: boolean;
  created_at: string;
};

export type RedisLock = {
  event_id: string;
  status: string;
  payload_hash: string;
  fencing_token: number;
  ttl_ms: number;
};

export type RedisLocksSnapshot = {
  available: boolean;
  circuit_open: boolean;
  simulated_outage: boolean;
  fencing_token: number;
  locks: RedisLock[];
};

export type WorkbenchPayload = {
  event_id: string;
  payment_id: string;
  amount_paise: number;
  currency: string;
  status: string;
  metadata?: Record<string, unknown>;
};

export type WorkbenchPreview = {
  event_id: string;
  payment_id: string;
  signature: string;
  canonical_json: string;
};

export type WorkbenchResult = {
  mode: string;
  event_id: string;
  payment_id: string;
  requests: number;
  accepted: number;
  rejected: number;
  transport_errors: number;
  status_counts: Record<string, number>;
  latency_ms: number;
  kafka_partition_key: string;
  lock_layer: string;
  signature: string;
  canonical_json: string;
};

export type WorkbenchMode = "single" | "burst" | "tamper" | "bad_hmac";

export type ConsoleView =
  | "events"
  | "orders"
  | "outbox"
  | "locks"
  | "mismatches"
  | "workbench";

export type EventFilter =
  | "all"
  | "completed"
  | "duplicate_blocked"
  | "processing"
  | "hash_mismatch";
