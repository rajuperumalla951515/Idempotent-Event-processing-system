package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/rajuperumalla951515/idempotent-event-processing-system/src/shared"
)

type Consumer struct {
	reader    *kafka.Reader
	processor *Processor
	logger    *slog.Logger
	workerID  string
}

func NewConsumer(brokers []string, topic, groupID, workerID string, processor *Processor, logger *slog.Logger) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 0,
	})
	return &Consumer{reader: reader, processor: processor, logger: logger, workerID: workerID}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

func (c *Consumer) Run(ctx context.Context) error {
	for {
		message, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("fetch kafka message: %w", err)
		}
		var envelope shared.Envelope
		if err := json.Unmarshal(message.Value, &envelope); err != nil {
			c.log(slog.LevelError, "discarding malformed kafka message", "", 0, "error", err.Error())
			if err := c.reader.CommitMessages(ctx, message); err != nil {
				return fmt.Errorf("commit malformed kafka message: %w", err)
			}
			continue
		}
		for {
			err = c.processor.Handle(ctx, envelope)
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return nil
			}
			c.log(slog.LevelError, "event processing failed; retrying without committing offset",
				envelope.Event.EventID, 0, "error", err.Error())
			timer := time.NewTimer(time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
		}
		if err := c.reader.CommitMessages(ctx, message); err != nil {
			return fmt.Errorf("commit kafka message: %w", err)
		}
	}
}

func (c *Consumer) log(level slog.Level, message, eventID string, token int64, args ...any) {
	shared.EventLog(c.logger, level, message, eventID, c.workerID, token, args...)
}
