// Package worker implements the common worker loop: consume requested/retry
// events, deduplicate with Redis SETNX, run a stage handler, and publish
// completion / retry / DLQ events.
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/pipeforge/pipeforge/pkg/events"
	"github.com/pipeforge/pipeforge/pkg/kafka"
	"github.com/redis/go-redis/v9"
	kafkago "github.com/segmentio/kafka-go"
)

type Handler func(context.Context, events.Event) (events.Event, error)

type Runner struct {
	Stage       string
	Brokers     []string
	Writer      *kafkago.Writer
	Redis       *redis.Client
	Log         *slog.Logger
	Handle      Handler
	MaxAttempts int
}

func requestedTopic(stage string) string {
	switch stage {
	case "thumbnail":
		return events.ThumbnailReq
	case "ocr":
		return events.OCRReq
	case "transcode":
		return events.TranscodeReq
	}
	return ""
}

func (r *Runner) Run(ctx context.Context) error {
	if r.MaxAttempts < 1 {
		r.MaxAttempts = 5
	}
	readerReq := kafka.NewReader(r.Brokers, requestedTopic(r.Stage), "worker-"+r.Stage)
	readerRetry := kafka.NewReader(r.Brokers, events.StageRetry, "worker-"+r.Stage+"-retry")

	errCh := make(chan error, 2)
	go func() {
		errCh <- kafka.Consume(ctx, readerReq, r.Log, func(c context.Context, m kafkago.Message) error {
			ev, err := events.Decode(m.Value)
			if err != nil {
				return err
			}
			return r.process(c, ev)
		})
	}()
	go func() {
		errCh <- kafka.Consume(ctx, readerRetry, r.Log, func(c context.Context, m kafkago.Message) error {
			ev, err := events.Decode(m.Value)
			if err != nil {
				return err
			}
			if ev.Stage != r.Stage {
				return nil // another worker's retry, fanned out to us
			}
			if wait := time.Until(time.Unix(0, ev.NotBefore)); wait > 0 {
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(wait):
				}
			}
			return r.process(c, ev)
		})
	}()

	select {
	case <-ctx.Done():
		return nil
	case err := <-errCh:
		return err
	}
}

func (r *Runner) process(ctx context.Context, ev events.Event) error {
	if ev.Attempt == 0 {
		ev.Attempt = 1
	}
	idemKey := fmt.Sprintf("pf:idem:%s:%s:%d", r.Stage, ev.StageID, ev.Attempt)
	ok, err := r.Redis.SetNX(ctx, idemKey, "1", time.Hour).Result()
	if err != nil {
		return fmt.Errorf("idempotency check: %w", err)
	}
	if !ok {
		r.Log.Debug("duplicate event skipped", "stage_id", ev.StageID, "attempt", ev.Attempt)
		return nil
	}

	updated, err := r.Handle(ctx, ev)
	if err == nil {
		done := updated
		done.Type = events.StageCompleted
		done.Error = ""
		return kafka.Publish(ctx, r.Writer, events.StageCompleted, ev.FileID, done)
	}

	r.Log.Warn("stage failed", "stage", r.Stage, "stage_id", ev.StageID, "error", err)
	failed := ev
	failed.Type = events.StageFailed
	failed.Error = err.Error()
	if pubErr := kafka.Publish(ctx, r.Writer, events.StageFailed, ev.FileID, failed); pubErr != nil {
		return pubErr
	}

	if ev.Attempt >= r.MaxAttempts {
		dlq := ev
		dlq.Type = events.StageDLQ
		dlq.Error = err.Error()
		return kafka.Publish(ctx, r.Writer, events.StageDLQ, ev.FileID, dlq)
	}

	retry := ev
	retry.Type = events.StageRetry
	retry.Attempt = ev.Attempt + 1
	retry.Error = err.Error()
	backoff := time.Duration(1<<uint(retry.Attempt-1)) * time.Second
	retry.NotBefore = time.Now().Add(backoff).UnixNano()
	return kafka.Publish(ctx, r.Writer, events.StageRetry, ev.FileID, retry)
}
