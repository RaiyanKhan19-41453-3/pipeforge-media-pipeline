package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pipeforge/pipeforge/internal/router"
	"github.com/pipeforge/pipeforge/pkg/config"
	"github.com/pipeforge/pipeforge/pkg/db"
	"github.com/pipeforge/pipeforge/pkg/events"
	"github.com/pipeforge/pipeforge/pkg/httpserver"
	"github.com/pipeforge/pipeforge/pkg/kafka"
	"github.com/pipeforge/pipeforge/pkg/logging"
	"github.com/pipeforge/pipeforge/pkg/outbox"
	kafkago "github.com/segmentio/kafka-go"
)

func main() {
	log := logging.New("router-svc")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := config.MustGet("JOBS_DATABASE_URL")
	if err := db.Migrate(dbURL, "migrations/jobs"); err != nil {
		log.Error("migrations failed", "error", err)
		os.Exit(1)
	}
	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		log.Error("database connect failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	brokers := kafka.Brokers("kafka:9092")
	writer := kafka.NewWriter(brokers)
	defer writer.Close()
	relay := outbox.New(&outbox.PGStore{Pool: pool}, &outbox.KafkaPublisher{Writer: writer}, log)
	svc := router.New(pool)

	base := httpserver.New("router-svc", log, svc.Healthy)
	srv := &http.Server{
		Addr:              ":" + config.Get("HTTP_PORT", "8080"),
		Handler:           base.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	type stream struct {
		topic string
		group string
		fn    func(context.Context, events.Event) error
	}
	streams := []stream{
		{events.FileUploaded, "router", svc.HandleFileUpload},
		{events.StageCompleted, "router-aggregator", svc.HandleStageCompleted},
		{events.StageFailed, "router-failures", func(c context.Context, e events.Event) error {
			return svc.HandleStageFailure(c, e, "failed")
		}},
		{events.StageDLQ, "router-failures", func(c context.Context, e events.Event) error {
			return svc.HandleStageFailure(c, e, "dead")
		}},
	}

	go func() {
		if err := relay.Run(ctx); err != nil {
			log.Error("relay stopped", "error", err)
		}
	}()
	go func() {
		log.Info("router-svc listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http server failed", "error", err)
		}
	}()
	for _, s := range streams {
		reader := kafka.NewReader(brokers, s.topic, s.group)
		fn := s.fn
		go func() {
			err := kafka.Consume(ctx, reader, log, func(c context.Context, m kafkago.Message) error {
				ev, err := events.Decode(m.Value)
				if err != nil {
					return err
				}
				return fn(c, ev)
			})
			if err != nil {
				log.Error("consumer stopped", "topic", s.topic, "error", err)
			}
		}()
	}

	<-ctx.Done()
	log.Info("shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("router-svc stopped")
}
