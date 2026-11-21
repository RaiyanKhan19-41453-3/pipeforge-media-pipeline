package kafka

import (
	"context"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

// Consume reads one message at a time and commits only after handle succeeds.
// On failure it stops immediately: kafka-go commits offsets as a per-partition
// high-water mark, so continuing to fetch would silently skip the failed
// message. ConsumeForever recreates the reader, which resumes from the last
// committed offset and therefore redelivers it.
// Malformed (poison) messages must be logged and skipped by the handler itself
// by returning nil; handlers are idempotent so redelivery is safe.
func Consume(ctx context.Context, r *kafka.Reader, log *slog.Logger, handle func(context.Context, kafka.Message) error) error {
	defer r.Close()
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if err := handle(ctx, m); err != nil {
			if log != nil {
				log.Error("message handler failed; stopping consumer for redelivery",
					"topic", m.Topic, "partition", m.Partition, "offset", m.Offset, "error", err)
			}
			return err
		}
		if err := r.CommitMessages(ctx, m); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

// ConsumeForever restarts a consumer with a fresh reader after a broker or
// commit failure, until the context is cancelled. A reader cannot be reused
// after Close, so callers supply a factory.
func ConsumeForever(ctx context.Context, newReader func() *kafka.Reader, log *slog.Logger, handle func(context.Context, kafka.Message) error) {
	for {
		err := Consume(ctx, newReader(), log, handle)
		if ctx.Err() != nil {
			return
		}
		if log != nil {
			log.Warn("consumer stopped; restarting in 2s", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}
