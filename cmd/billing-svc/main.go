package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/internal/billing"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/config"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/db"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/httpserver"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/kafka"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/logging"
	kafkago "github.com/segmentio/kafka-go"
)

func main() {
	log := logging.New("billing-svc")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := config.MustGet("BILLING_DATABASE_URL")
	if err := db.Migrate(dbURL, "migrations/billing"); err != nil {
		log.Error("migrations failed", "error", err)
		os.Exit(1)
	}
	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		log.Error("database connect failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()
	svc := billing.New(pool)

	base := httpserver.New("billing-svc", log, svc.Healthy)
	billing.MountHTTP(base.Router, svc)
	srv := &http.Server{
		Addr:              ":" + config.Get("HTTP_PORT", "8080"),
		Handler:           base.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	brokers := kafka.Brokers("kafka:9092")
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Add(1)
	go func() {
		defer wg.Done()
		kafka.ConsumeForever(ctx, func() *kafkago.Reader {
			return kafka.NewReader(brokers, events.StageCompleted, "billing")
		}, log, func(c context.Context, m kafkago.Message) error {
			ev, err := events.Decode(m.Value)
			if err != nil {
				log.Warn("skipping malformed event", "topic", m.Topic, "error", err)
				return nil
			}
			return svc.HandleStageCompleted(c, ev)
		})
	}()

	go func() {
		log.Info("billing-svc listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http server failed", "error", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("billing-svc stopped")
}
