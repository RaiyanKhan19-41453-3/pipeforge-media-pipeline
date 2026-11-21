package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/internal/status"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/config"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/db"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/httpserver"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/kafka"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/logging"
	kafkago "github.com/segmentio/kafka-go"
)

func main() {
	log := logging.New("status-svc")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := config.MustGet("STATUS_DATABASE_URL")
	if err := db.Migrate(dbURL, "migrations/status"); err != nil {
		log.Error("migrations failed", "error", err)
		os.Exit(1)
	}
	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		log.Error("database connect failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()
	svc := status.New(pool)

	base := httpserver.New("status-svc", log, svc.Healthy)
	status.MountHTTP(base.Router, svc)
	srv := &http.Server{
		Addr:              ":" + config.Get("HTTP_PORT", "8080"),
		Handler:           base.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	brokers := kafka.Brokers("kafka:9092")
	type stream struct {
		topic, group string
		fn           func(context.Context, events.Event) error
	}
	streams := []stream{
		{events.FileUploaded, "status", svc.HandleFileUpload},
		{events.ThumbnailReq, "status-requested", svc.HandleRequested},
		{events.OCRReq, "status-requested", svc.HandleRequested},
		{events.TranscodeReq, "status-requested", svc.HandleRequested},
		{events.StageCompleted, "status-stages", svc.HandleStageCompleted},
		{events.JobCompleted, "status-jobs", svc.HandleJobCompleted},
		{events.StageFailed, "status-failures", func(c context.Context, e events.Event) error {
			return svc.HandleStageFailure(c, e, "failed")
		}},
		{events.StageDLQ, "status-failures", func(c context.Context, e events.Event) error {
			return svc.HandleStageFailure(c, e, "dead")
		}},
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, s := range streams {
		topic, group, fn := s.topic, s.group, s.fn
		wg.Add(1)
		go func() {
			defer wg.Done()
			kafka.ConsumeForever(ctx, func() *kafkago.Reader {
				return kafka.NewReader(brokers, topic, group)
			}, log, func(c context.Context, m kafkago.Message) error {
				ev, err := events.Decode(m.Value)
				if err != nil {
					log.Warn("skipping malformed event", "topic", m.Topic, "error", err)
					return nil
				}
				return fn(c, ev)
			})
		}()
	}

	go func() {
		log.Info("status-svc listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http server failed", "error", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("status-svc stopped")
}
