package shared

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type LockStatus string

const (
	LockAcquired  LockStatus = "acquired"
	LockDuplicate LockStatus = "duplicate"
	LockMismatch  LockStatus = "mismatch"
	LockContended LockStatus = "contended"
)

type LockResult struct {
	Status LockStatus
	Token  int64
}

type RedisHealth struct {
	Available       bool
	CircuitOpen     bool
	SimulatedOutage bool
	Latency         time.Duration
	FencingToken    int64
}

type RedisLock struct {
	EventID      string
	Status       string
	PayloadHash  string
	FencingToken int64
	TTL          time.Duration
}

type IdempotencyManager struct {
	client    *redis.Client
	timeout   time.Duration
	breaker   sync.Mutex
	failures  int
	openUntil time.Time
}

var ErrSimulatedRedisOutage = errors.New("redis outage is simulated")

const completeScript = `
local value = redis.call("GET", KEYS[1])
if not value then return 0 end
local record = cjson.decode(value)
if tostring(record.token) ~= ARGV[1] then return 0 end
record.status = "COMPLETED"
redis.call("SET", KEYS[1], cjson.encode(record), "EX", ARGV[2])
return 1
`

func NewIdempotencyManager(address, password string, timeout time.Duration) *IdempotencyManager {
	return &IdempotencyManager{
		client: redis.NewClient(&redis.Options{
			Addr: address, Password: password, DialTimeout: timeout,
			ReadTimeout: timeout, WriteTimeout: timeout,
		}),
		timeout: timeout,
	}
}

func (m *IdempotencyManager) Close() error {
	return m.client.Close()
}

func (m *IdempotencyManager) Acquire(ctx context.Context, eventID, payloadHash string) (LockResult, error) {
	if err := m.allowRedis(); err != nil {
		return LockResult{}, err
	}
	opCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	simulatedOutage, err := m.readSimulatedOutage(opCtx)
	if err != nil {
		m.recordFailure()
		return LockResult{}, fmt.Errorf("read simulated redis outage state: %w", err)
	}
	if simulatedOutage {
		return LockResult{}, ErrSimulatedRedisOutage
	}
	token, err := m.client.Incr(opCtx, "idem:fencing_token").Result()
	if err != nil {
		m.recordFailure()
		return LockResult{}, fmt.Errorf("increment redis fencing token: %w", err)
	}
	value, err := json.Marshal(map[string]any{
		"status": "PROCESSING",
		"hash":   payloadHash,
		"token":  strconv.FormatInt(token, 10),
	})
	if err != nil {
		return LockResult{}, fmt.Errorf("encode redis lock: %w", err)
	}
	key := "idem:event:" + eventID
	created, err := m.client.SetNX(opCtx, key, value, 30*time.Second).Result()
	if err != nil {
		m.recordFailure()
		return LockResult{}, fmt.Errorf("acquire redis lock: %w", err)
	}
	if created {
		m.recordSuccess()
		return LockResult{Status: LockAcquired, Token: token}, nil
	}
	result, err := m.inspect(opCtx, key, payloadHash)
	if err != nil {
		m.recordFailure()
		return LockResult{}, err
	}
	m.recordSuccess()
	return result, nil
}

func (m *IdempotencyManager) inspect(ctx context.Context, key, payloadHash string) (LockResult, error) {
	value, err := m.client.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return LockResult{Status: LockContended}, nil
	}
	if err != nil {
		return LockResult{}, fmt.Errorf("read existing redis lock: %w", err)
	}
	var record struct {
		Status string `json:"status"`
		Hash   string `json:"hash"`
		Token  string `json:"token"`
	}
	if err := json.Unmarshal(value, &record); err != nil {
		return LockResult{}, fmt.Errorf("decode existing redis lock: %w", err)
	}
	token, err := strconv.ParseInt(record.Token, 10, 64)
	if err != nil {
		return LockResult{}, fmt.Errorf("parse existing redis fencing token: %w", err)
	}
	if record.Hash != payloadHash {
		return LockResult{Status: LockMismatch, Token: token}, nil
	}
	if record.Status == "COMPLETED" {
		return LockResult{Status: LockDuplicate, Token: token}, nil
	}
	return LockResult{Status: LockContended, Token: token}, nil
}

func (m *IdempotencyManager) Complete(ctx context.Context, eventID string, token int64) (bool, error) {
	if err := m.allowRedis(); err != nil {
		return false, err
	}
	opCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	result, err := m.client.Eval(opCtx, completeScript,
		[]string{"idem:event:" + eventID}, strconv.FormatInt(token, 10), 86400).Int()
	if err != nil {
		m.recordFailure()
		return false, fmt.Errorf("complete redis idempotency state: %w", err)
	}
	m.recordSuccess()
	return result == 1, nil
}

func (m *IdempotencyManager) SimulatedOutage(ctx context.Context) (bool, error) {
	if err := m.allowRedis(); err != nil {
		return false, err
	}
	opCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	simulatedOutage, err := m.readSimulatedOutage(opCtx)
	if err != nil {
		m.recordFailure()
		return false, fmt.Errorf("read simulated redis outage state: %w", err)
	}
	m.recordSuccess()
	return simulatedOutage, nil
}

func (m *IdempotencyManager) SetSimulatedOutage(ctx context.Context, simulatedOutage bool) error {
	if err := m.allowRedis(); err != nil {
		return err
	}
	opCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	var err error
	if simulatedOutage {
		err = m.client.Set(opCtx, "idem:simulate_outage", "1", 0).Err()
	} else {
		err = m.client.Del(opCtx, "idem:simulate_outage").Err()
	}
	if err != nil {
		m.recordFailure()
		return fmt.Errorf("set simulated redis outage state: %w", err)
	}
	m.recordSuccess()
	return nil
}

func (m *IdempotencyManager) readSimulatedOutage(ctx context.Context) (bool, error) {
	value, err := m.client.Get(ctx, "idem:simulate_outage").Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return value == "1", nil
}

func (m *IdempotencyManager) Health(ctx context.Context) (RedisHealth, error) {
	state := RedisHealth{CircuitOpen: m.circuitOpen()}
	if state.CircuitOpen {
		return state, nil
	}
	opCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	started := time.Now()
	if err := m.client.Ping(opCtx).Err(); err != nil {
		m.recordFailure()
		return state, fmt.Errorf("ping redis: %w", err)
	}
	simulatedOutage, err := m.readSimulatedOutage(opCtx)
	if err != nil {
		m.recordFailure()
		return state, fmt.Errorf("read simulated redis outage state: %w", err)
	}
	token, err := m.client.Get(opCtx, "idem:fencing_token").Int64()
	if errors.Is(err, redis.Nil) {
		token = 0
	} else if err != nil {
		m.recordFailure()
		return state, fmt.Errorf("read redis fencing token: %w", err)
	}
	m.recordSuccess()
	state.Available = true
	state.SimulatedOutage = simulatedOutage
	state.CircuitOpen = simulatedOutage
	state.Latency = time.Since(started)
	state.FencingToken = token
	return state, nil
}

func (m *IdempotencyManager) Locks(ctx context.Context, limit int) ([]RedisLock, bool, error) {
	if limit <= 0 {
		return nil, m.circuitOpen(), nil
	}
	if m.circuitOpen() {
		return []RedisLock{}, true, nil
	}
	opCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	simulatedOutage, err := m.readSimulatedOutage(opCtx)
	if err != nil {
		m.recordFailure()
		return nil, false, fmt.Errorf("read simulated redis outage state: %w", err)
	}
	if simulatedOutage {
		return []RedisLock{}, true, nil
	}

	keys := make([]string, 0, limit)
	var cursor uint64
	for len(keys) < limit {
		page, nextCursor, err := m.client.Scan(opCtx, cursor, "idem:event:*", int64(limit)).Result()
		if err != nil {
			m.recordFailure()
			return nil, false, fmt.Errorf("scan redis idempotency locks: %w", err)
		}
		remaining := limit - len(keys)
		if len(page) > remaining {
			page = page[:remaining]
		}
		keys = append(keys, page...)
		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}

	locks := make([]RedisLock, 0, len(keys))
	if len(keys) == 0 {
		m.recordSuccess()
		return locks, false, nil
	}
	pipe := m.client.Pipeline()
	values := make([]*redis.StringCmd, len(keys))
	ttls := make([]*redis.DurationCmd, len(keys))
	for i, key := range keys {
		values[i] = pipe.Get(opCtx, key)
		ttls[i] = pipe.PTTL(opCtx, key)
	}
	if _, err := pipe.Exec(opCtx); err != nil && !errors.Is(err, redis.Nil) {
		m.recordFailure()
		return nil, false, fmt.Errorf("read redis idempotency locks: %w", err)
	}
	for i, value := range values {
		raw, err := value.Bytes()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			m.recordFailure()
			return nil, false, fmt.Errorf("decode redis idempotency lock: %w", err)
		}
		var record struct {
			Status string `json:"status"`
			Hash   string `json:"hash"`
			Token  string `json:"token"`
		}
		if err := json.Unmarshal(raw, &record); err != nil {
			m.recordFailure()
			return nil, false, fmt.Errorf("decode redis idempotency lock state: %w", err)
		}
		token, err := strconv.ParseInt(record.Token, 10, 64)
		if err != nil {
			m.recordFailure()
			return nil, false, fmt.Errorf("parse redis idempotency fencing token: %w", err)
		}
		locks = append(locks, RedisLock{
			EventID: strings.TrimPrefix(keys[i], "idem:event:"), Status: record.Status,
			PayloadHash: record.Hash, FencingToken: token, TTL: ttls[i].Val(),
		})
	}
	m.recordSuccess()
	return locks, false, nil
}

func (m *IdempotencyManager) circuitOpen() bool {
	m.breaker.Lock()
	defer m.breaker.Unlock()
	return time.Now().Before(m.openUntil)
}

func (m *IdempotencyManager) allowRedis() error {
	m.breaker.Lock()
	defer m.breaker.Unlock()
	if time.Now().Before(m.openUntil) {
		return errors.New("redis circuit breaker is open")
	}
	return nil
}

func (m *IdempotencyManager) recordFailure() {
	m.breaker.Lock()
	defer m.breaker.Unlock()
	m.failures++
	if m.failures >= 3 {
		m.openUntil = time.Now().Add(time.Second)
	}
}

func (m *IdempotencyManager) recordSuccess() {
	m.breaker.Lock()
	defer m.breaker.Unlock()
	m.failures = 0
	m.openUntil = time.Time{}
}
