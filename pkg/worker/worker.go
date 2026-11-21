// Package worker implements the common worker loop: consume requested/retry
// events, deduplicate with Redis SETNX, run a stage handler, and publish
// completion / retry / DLQ events.
package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/kafka"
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
	stage, brokers := r.Stage, r.Brokers
	var wg sync.WaitGroup
	wg.Add(2)
	defer wg.Wait() // finish in-flight message before clients are closed in main

	go func() {
		defer wg.Done()
		kafka.ConsumeForever(ctx, func() *kafkago.Reader {
			return kafka.NewReader(brokers, requestedTopic(stage), "worker-"+stage)
		}, r.Log, func(c context.Context, m kafkago.Message) error {
			ev, err := events.Decode(m.Value)
			if err != nil {
				r.Log.Warn("skipping malformed event", "topic", m.Topic, "error", err)
				return nil
			}
			return r.process(c, ev)
		})
	}()
	go func() {
		defer wg.Done()
		kafka.ConsumeForever(ctx, func() *kafkago.Reader {
			return kafka.NewReader(brokers, events.StageRetry, "worker-"+stage+"-retry")
		}, r.Log, func(c context.Context, m kafkago.Message) error {
			ev, err := events.Decode(m.Value)
			if err != nil {
				r.Log.Warn("skipping malformed event", "topic", m.Topic, "error", err)
				return nil
			}
			if ev.Stage != stage {
				return nil // another worker's retry, fanned out to us
			}
			if wait := time.Until(time.Unix(0, ev.NotBefore)); wait > 0 {
				select {
				case <-ctx.Done():
					// Return an error so the offset is NOT committed; the
					// retry event will be redelivered after restart.
					return ctx.Err()
				case <-time.After(wait):
				}
			}
			return r.process(c, ev)
		})
	}()

	<-ctx.Done()
	return nil
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "...(truncated)"
}

func (r *Runner) process(ctx context.Context, ev events.Event) error {
	if ev.Attempt == 0 {
		ev.Attempt = 1
	}
	idemKey := fmt.Sprintf("pf:idem:%s:%s:%d", r.Stage, ev.StageID, ev.Attempt)
	resultKey := idemKey + ":result"
	ok, err := r.Redis.SetNX(ctx, idemKey, "1", time.Hour).Result()
	if err != nil {
		return fmt.Errorf("idempotency check: %w", err)
	}
	if !ok {
		// A previous claim may have finished the side effects but died before
		// publishing stage.completed. If the result was cached, just republish.
		if cached, getErr := r.Redis.Get(ctx, resultKey).Bytes(); getErr == nil && len(cached) > 0 {
			var done events.Event
			if json.Unmarshal(cached, &done) == nil {
				r.Log.Debug("republishing cached completion", "stage_id", ev.StageID)
				return kafka.Publish(ctx, r.Writer, events.StageCompleted, ev.FileID, done)
			}
		}
		// No result: the claim died before finishing. Release it and redeliver.
		r.Log.Warn("releasing stale idempotency claim", "stage_id", ev.StageID)
		_ = r.Redis.Del(ctx, resultKey).Err()
	}
	// Cleanup must work even when the request context was cancelled.
	releaseKey := func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = r.Redis.Del(cleanupCtx, idemKey, resultKey).Err()
	}

	updated, handleErr := r.Handle(ctx, ev)
	if handleErr == nil {
		done := updated
		done.Type = events.StageCompleted
		done.Error = ""
		if payload, marshalErr := json.Marshal(done); marshalErr == nil {
			// Cache first: a crash before the Kafka publish can then be
			// recovered by republishing this exact completion on redelivery.
			_ = r.Redis.Set(ctx, resultKey, payload, time.Hour).Err()
		}
		if pubErr := kafka.Publish(ctx, r.Writer, events.StageCompleted, ev.FileID, done); pubErr != nil {
			return pubErr // keys intentionally kept for recovery
		}
		return nil
	}

	// Release the keys: a retry carries a new attempt number, and if publishing
	// the failure event itself fails, redelivery must be able to try again.
	releaseKey()

	errText := truncate(handleErr.Error(), 2000)
	r.Log.Warn("stage failed", "stage", r.Stage, "stage_id", ev.StageID, "error", errText)
	failed := ev
	failed.Type = events.StageFailed
	failed.Error = errText
	if pubErr := kafka.Publish(ctx, r.Writer, events.StageFailed, ev.FileID, failed); pubErr != nil {
		return pubErr
	}

	if ev.Attempt >= r.MaxAttempts {
		dlq := ev
		dlq.Type = events.StageDLQ
		dlq.Error = errText
		return kafka.Publish(ctx, r.Writer, events.StageDLQ, ev.FileID, dlq)
	}

	retry := ev
	retry.Type = events.StageRetry
	retry.Attempt = ev.Attempt + 1
	retry.Error = errText
	backoff := time.Duration(1<<uint(retry.Attempt-1)) * time.Second
	retry.NotBefore = time.Now().Add(backoff).UnixNano()
	return kafka.Publish(ctx, r.Writer, events.StageRetry, ev.FileID, retry)
}
