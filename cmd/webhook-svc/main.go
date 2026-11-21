package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/internal/webhooks"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/config"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/db"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/httpserver"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/kafka"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/logging"
	kafkago "github.com/segmentio/kafka-go"
)

func main() {
	log := logging.New("webhook-svc")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := config.MustGet("WEBHOOKS_DATABASE_URL")
	if err := db.Migrate(dbURL, "migrations/webhooks"); err != nil {
		log.Error("migrations failed", "error", err)
		os.Exit(1)
	}
	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		log.Error("database connect failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()
	svc := webhooks.New(pool, log)
	if err := svc.Recover(ctx); err != nil {
		log.Error("webhook recovery failed", "error", err)
	}

	base := httpserver.New("webhook-svc", log, svc.Healthy)
	webhooks.MountHTTP(base.Router, svc)
	srv := &http.Server{
		Addr:              ":" + config.Get("HTTP_PORT", "8080"),
		Handler:           base.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	brokers := kafka.Brokers("kafka:9092")
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, topic := range []string{
		events.StageCompleted, events.StageFailed, events.StageRetry, events.StageDLQ,
		events.JobCompleted,
	} {
		t := topic
		wg.Add(1)
		go func() {
			defer wg.Done()
			kafka.ConsumeForever(ctx, func() *kafkago.Reader {
				return kafka.NewReader(brokers, t, "webhook")
			}, log, func(c context.Context, m kafkago.Message) error {
				ev, err := events.Decode(m.Value)
				if err != nil {
					log.Warn("skipping malformed event", "topic", m.Topic, "error", err)
					return nil
				}
				return svc.HandleEvent(c, ev)
			})
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := svc.RunDispatcher(ctx, 500*time.Millisecond); err != nil {
			log.Error("dispatcher stopped", "error", err)
		}
	}()
	go func() {
		log.Info("webhook-svc listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http server failed", "error", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("webhook-svc stopped")
}
