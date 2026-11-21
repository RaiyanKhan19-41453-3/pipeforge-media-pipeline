package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/internal/ingest"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/config"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/db"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/httpserver"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/kafka"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/logging"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/outbox"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/storage"
)

func main() {
	log := logging.New("ingest-svc")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := config.MustGet("INGEST_DATABASE_URL")
	if err := db.Migrate(dbURL, "migrations/ingest"); err != nil {
		log.Error("migrations failed", "error", err)
		os.Exit(1)
	}
	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		log.Error("database connect failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	st, err := storage.New(
		config.MustGet("MINIO_ENDPOINT"),
		config.MustGet("MINIO_ACCESS_KEY"),
		config.MustGet("MINIO_SECRET_KEY"),
		config.Get("MINIO_BUCKET", "pipeforge"),
		config.GetBool("MINIO_SECURE", false),
	)
	if err != nil {
		log.Error("minio failed", "error", err)
		os.Exit(1)
	}

	brokers := kafka.Brokers("kafka:9092")
	writer := kafka.NewWriter(brokers)
	defer writer.Close()
	relay := outbox.New(&outbox.PGStore{Pool: pool}, &outbox.KafkaPublisher{Writer: writer}, log)

	svc := ingest.New(pool, st)
	base := httpserver.New("ingest-svc", log, svc.Healthy)
	ingest.MountHTTP(base.Router, svc, config.GetInt64("MAX_UPLOAD_BYTES", 52428800))
	srv := &http.Server{
		Addr:              ":" + config.Get("HTTP_PORT", "8080"),
		Handler:           base.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := relay.Run(ctx); err != nil {
			log.Error("relay stopped", "error", err)
		}
	}()
	go func() {
		log.Info("ingest-svc listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http server failed", "error", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("ingest-svc stopped")
}
