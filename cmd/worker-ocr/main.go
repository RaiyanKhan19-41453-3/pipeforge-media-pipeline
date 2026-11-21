package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/internal/ocr"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/cache"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/config"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/db"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/httpserver"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/kafka"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/logging"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/storage"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/worker"
)

func main() {
	log := logging.New("worker-ocr")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := config.MustGet("OCR_DATABASE_URL")
	if err := db.Migrate(dbURL, "migrations/ocr"); err != nil {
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
	rdb, err := cache.New(config.Get("REDIS_ADDR", "redis:6379"))
	if err != nil {
		log.Error("redis failed", "error", err)
		os.Exit(1)
	}
	defer rdb.Close()
	brokers := kafka.Brokers("kafka:9092")
	writer := kafka.NewWriter(brokers)
	defer writer.Close()

	proc := &ocr.Processor{Storage: st, DB: pool, TmpDir: os.TempDir()}
	runner := &worker.Runner{
		Stage: "ocr", Brokers: brokers, Writer: writer, Redis: rdb, Log: log,
		MaxAttempts: config.GetInt("MAX_ATTEMPTS", 5),
		Handle:      proc.Process,
	}

	base := httpserver.New("worker-ocr", log, proc.Healthy)
	srv := &http.Server{
		Addr:              ":" + config.Get("HTTP_PORT", "8080"),
		Handler:           base.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Info("ocr worker listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http server failed", "error", err)
		}
	}()
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := runner.Run(ctx); err != nil {
			log.Error("worker stopped", "error", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("worker-ocr stopped")
}
