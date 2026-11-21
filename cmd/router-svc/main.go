package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/internal/router"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/config"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/db"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/httpserver"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/kafka"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/logging"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/outbox"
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

	wgRelay := sync.WaitGroup{}
	wgRelay.Add(1)
	defer wgRelay.Wait()
	go func() {
		defer wgRelay.Done()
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
	var wg sync.WaitGroup
	defer wg.Wait() // finish in-flight messages before pool.Close() in defer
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

	<-ctx.Done()
	log.Info("shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("router-svc stopped")
}
