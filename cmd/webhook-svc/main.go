package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pipeforge/pipeforge/internal/webhooks"
	"github.com/pipeforge/pipeforge/pkg/config"
	"github.com/pipeforge/pipeforge/pkg/db"
	"github.com/pipeforge/pipeforge/pkg/events"
	"github.com/pipeforge/pipeforge/pkg/httpserver"
	"github.com/pipeforge/pipeforge/pkg/kafka"
	"github.com/pipeforge/pipeforge/pkg/logging"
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

	base := httpserver.New("webhook-svc", log, svc.Healthy)
	webhooks.MountHTTP(base.Router, svc)
	srv := &http.Server{
		Addr:              ":" + config.Get("HTTP_PORT", "8080"),
		Handler:           base.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	brokers := kafka.Brokers("kafka:9092")
	for _, topic := range []string{events.StageCompleted, events.JobCompleted} {
		reader := kafka.NewReader(brokers, topic, "webhook")
		go func(t string) {
			err := kafka.Consume(ctx, reader, log, func(c context.Context, m kafkago.Message) error {
				ev, err := events.Decode(m.Value)
				if err != nil {
					return err
				}
				return svc.HandleEvent(c, ev)
			})
			if err != nil {
				log.Error("consumer stopped", "topic", t, "error", err)
			}
		}(topic)
	}
	go func() {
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
