package shared

import (
	"context"
	"log/slog"
	"os"
)

func NewLogger(service string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, nil)).With(
		slog.String("service", service),
	)
}

func EventLog(logger *slog.Logger, level slog.Level, message, eventID, workerID string, fencingToken int64, args ...any) {
	attributes := []any{
		slog.String("event_id", eventID),
		slog.String("worker_id", workerID),
		slog.Int64("fencing_token", fencingToken),
	}
	attributes = append(attributes, args...)
	logger.Log(context.Background(), level, message, attributes...)
}
