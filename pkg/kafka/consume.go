package kafka

import (
	"context"
	"log/slog"

	"github.com/segmentio/kafka-go"
)

// Consume reads one message at a time, runs handle, then commits the offset.
// Failures are handled inside handle (e.g. by publishing a retry event), so a
// handled message is always committed — at-least-once with idempotent handlers.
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
		if err := handle(ctx, m); err != nil && log != nil {
			log.Error("message handler failed", "topic", m.Topic, "error", err)
		}
		if err := r.CommitMessages(ctx, m); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}
