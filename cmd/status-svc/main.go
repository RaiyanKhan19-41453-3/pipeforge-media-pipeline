package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pipeforge/pipeforge/internal/status"
	"github.com/pipeforge/pipeforge/pkg/config"
	"github.com/pipeforge/pipeforge/pkg/db"
	"github.com/pipeforge/pipeforge/pkg/events"
	"github.com/pipeforge/pipeforge/pkg/httpserver"
	"github.com/pipeforge/pipeforge/pkg/kafka"
	"github.com/pipeforge/pipeforge/pkg/logging"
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
	for _, s := range streams {
		reader := kafka.NewReader(brokers, s.topic, s.group)
		fn := s.fn
		go func(topic string) {
			err := kafka.Consume(ctx, reader, log, func(c context.Context, m kafkago.Message) error {
				ev, err := events.Decode(m.Value)
				if err != nil {
					return err
				}
				return fn(c, ev)
			})
			if err != nil {
				log.Error("consumer stopped", "topic", topic, "error", err)
			}
		}(s.topic)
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
