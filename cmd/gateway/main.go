package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/internal/gateway"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/authclient"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/cache"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/config"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/httpserver"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/logging"
)

func main() {
	log := logging.New("gateway")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ac, err := authclient.New(config.Get("AUTH_GRPC_ADDR", "auth-svc:9090"))
	if err != nil {
		log.Error("auth client failed", "error", err)
		os.Exit(1)
	}
	defer ac.Close()
	rdb, err := cache.New(config.Get("REDIS_ADDR", "redis:6379"))
	if err != nil {
		log.Error("redis failed", "error", err)
		os.Exit(1)
	}
	defer rdb.Close()

	base := httpserver.New("gateway", log, func(c context.Context) error {
		return rdb.Ping(c).Err()
	})
	gwRouter := gateway.NewRouter(gateway.Config{
		AuthClient: ac,
		Redis:      rdb,
		IngestURL:  config.Get("INGEST_URL", "http://ingest-svc:8080"),
		StatusURL:  config.Get("STATUS_URL", "http://status-svc:8080"),
		WebhookURL: config.Get("WEBHOOK_URL", "http://webhook-svc:8080"),
		BillingURL: config.Get("BILLING_URL", "http://billing-svc:8080"),
		RateLimit:  config.GetInt("RATE_LIMIT_PER_MIN", 120),
		AuthCacheTTL: config.GetDuration("AUTH_CACHE_TTL", 5*time.Minute),
		Log:        log,
	})
	base.Router.Mount("/", gwRouter)

	srv := &http.Server{
		Addr:              ":" + config.Get("HTTP_PORT", "8080"),
		Handler:           base.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Info("gateway listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("gateway failed", "error", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("gateway stopped")
}
