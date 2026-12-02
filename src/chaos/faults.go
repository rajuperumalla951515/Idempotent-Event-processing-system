package chaos

import (
	"context"
	"time"
)

func Delay(ctx context.Context, duration time.Duration) error {
	if duration <= 0 {
		return nil
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func CrashAfterLock(enabled bool) {
	if enabled {
		panic("CHAOS_CRASH_AFTER_LOCK enabled")
	}
}
