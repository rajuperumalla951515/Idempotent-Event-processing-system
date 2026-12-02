package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/chaos"
	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/shared"
)

var (
	ErrContended       = errors.New("event lock is held by another worker")
	ErrStaleFence      = errors.New("event rejected by fencing guard")
	ErrPayloadMismatch = errors.New("event payload hash mismatch")
)

type Processor struct {
	pool     *pgxpool.Pool
	idem     *shared.IdempotencyManager
	metrics  *shared.Metrics
	logger   *slog.Logger
	workerID string
	delay    time.Duration
	crash    bool
}

func NewProcessor(pool *pgxpool.Pool, idem *shared.IdempotencyManager, metrics *shared.Metrics,
	logger *slog.Logger, workerID string, delay time.Duration, crashAfterLock bool) *Processor {
	return &Processor{
		pool: pool, idem: idem, metrics: metrics, logger: logger,
		workerID: workerID, delay: delay, crash: crashAfterLock,
	}
}

func (p *Processor) Handle(ctx context.Context, envelope shared.Envelope) error {
	started := time.Now()
	defer func() { p.metrics.ProcessingDuration.Observe(time.Since(started).Seconds()) }()

	event := envelope.Event
	calculatedHash, err := shared.CanonicalHash(event)
	if err != nil {
		return fmt.Errorf("invalid event: %w", err)
	}
	if calculatedHash != envelope.PayloadHash {
		p.metrics.PayloadMismatch.Inc()
		p.log(slog.LevelWarn, "message payload hash does not match critical fields", event.EventID, 0)
		return nil
	}

	result, redisErr := p.idem.Acquire(ctx, event.EventID, envelope.PayloadHash)
	fallback := redisErr != nil
	token := int64(0)
	if fallback {
		p.metrics.RedisFallbackExecutions.Inc()
		p.log(slog.LevelWarn, "redis unavailable; using postgres idempotency constraints", event.EventID, 0,
			"error", redisErr.Error())
	} else {
		token = result.Token
		switch result.Status {
		case shared.LockMismatch:
			p.metrics.PayloadMismatch.Inc()
			p.log(slog.LevelWarn, "event identifier reused with different financial fields", event.EventID, token)
			return nil
		case shared.LockDuplicate:
			p.metrics.DuplicatesBlocked.Inc()
			p.log(slog.LevelInfo, "duplicate event already completed", event.EventID, token)
			return nil
		case shared.LockContended:
			p.metrics.RedisLockContention.Inc()
			p.log(slog.LevelInfo, "event lock held; retrying after backoff", event.EventID, token)
			timer := time.NewTimer(500 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return ErrContended
			}
		case shared.LockAcquired:
		default:
			return fmt.Errorf("unexpected redis lock status %q", result.Status)
		}
		if p.crash {
			p.log(slog.LevelError, "chaos injection: exiting after acquiring lock", event.EventID, token)
			chaos.CrashAfterLock(true)
		}
	}

	if err := chaos.Delay(ctx, p.delay); err != nil {
		return err
	}

	err = p.executeTransaction(ctx, envelope, token, fallback)
	if errors.Is(err, ErrPayloadMismatch) {
		return nil
	}
	if errors.Is(err, ErrStaleFence) {
		p.log(slog.LevelWarn, "stale fencing token rejected by postgres", event.EventID, token)
		return nil
	}
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			p.metrics.DuplicatesBlocked.Inc()
			p.log(slog.LevelInfo, "database unique constraint suppressed duplicate", event.EventID, token,
				"constraint", pgErr.ConstraintName)
			return nil
		}
		return err
	}

	if !fallback {
		updated, completeErr := p.idem.Complete(ctx, event.EventID, token)
		if completeErr != nil {
			p.log(slog.LevelWarn, "database committed but redis completion failed", event.EventID, token,
				"error", completeErr.Error())
		} else if !updated {
			p.log(slog.LevelWarn, "redis completion skipped because fencing token changed", event.EventID, token)
		}
	}
	p.log(slog.LevelInfo, "event transaction committed", event.EventID, token)
	return nil
}

func (p *Processor) executeTransaction(ctx context.Context, envelope shared.Envelope, token int64, fallback bool) error {
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin event transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	event := envelope.Event
	tag, err := tx.Exec(ctx, `
		INSERT INTO processed_events (event_id, payload_hash, fencing_token, status)
		VALUES ($1, $2, $3, 'PROCESSING')
		ON CONFLICT (event_id) DO NOTHING`,
		event.EventID, envelope.PayloadHash, token)
	if err != nil {
		return fmt.Errorf("insert processed event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		var storedHash string
		var storedStatus string
		err = tx.QueryRow(ctx, `
			SELECT payload_hash, status FROM processed_events WHERE event_id = $1 FOR UPDATE`,
			event.EventID).Scan(&storedHash, &storedStatus)
		if err != nil {
			return fmt.Errorf("read existing processed event: %w", err)
		}
		if storedHash != envelope.PayloadHash {
			p.metrics.PayloadMismatch.Inc()
			p.log(slog.LevelWarn, "postgres detected event payload mismatch", event.EventID, token)
			return ErrPayloadMismatch
		}
		p.metrics.DuplicatesBlocked.Inc()
		p.log(slog.LevelInfo, "postgres detected previously processed event", event.EventID, token,
			"stored_status", storedStatus)
		return nil
	}

	orderTag, err := tx.Exec(ctx, `
		INSERT INTO orders (payment_id, amount_paise, currency, status, last_fencing_token)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (payment_id) DO UPDATE SET
			amount_paise = EXCLUDED.amount_paise,
			currency = EXCLUDED.currency,
			status = EXCLUDED.status,
			last_fencing_token = GREATEST(orders.last_fencing_token, EXCLUDED.last_fencing_token)
		WHERE $6 OR orders.last_fencing_token < EXCLUDED.last_fencing_token`,
		event.PaymentID, event.Amount, event.Currency, event.Status, token, fallback)
	if err != nil {
		return fmt.Errorf("upsert payment order: %w", err)
	}
	if orderTag.RowsAffected() == 0 {
		return ErrStaleFence
	}

	outboxPayload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode outbox payload: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox_events (aggregate_id, event_type, payload)
		VALUES ($1, 'ORDER_CONFIRMED', $2::jsonb)`,
		event.PaymentID, string(outboxPayload)); err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	response, err := json.Marshal(map[string]string{
		"event_id": event.EventID, "payment_id": event.PaymentID, "status": event.Status,
	})
	if err != nil {
		return fmt.Errorf("encode processed response: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE processed_events SET status = 'COMPLETED', response_payload = $2::jsonb
		WHERE event_id = $1`,
		event.EventID, string(response)); err != nil {
		return fmt.Errorf("mark event completed: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit event transaction: %w", err)
	}
	return nil
}

func (p *Processor) log(level slog.Level, message, eventID string, token int64, args ...any) {
	shared.EventLog(p.logger, level, message, eventID, p.workerID, token, args...)
}
