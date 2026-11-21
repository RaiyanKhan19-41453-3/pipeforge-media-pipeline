package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/internal/auth"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/config"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/db"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/httpserver"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/logging"
	authpb "github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/gen/auth"
	"google.golang.org/grpc"
)

func main() {
	log := logging.New("auth-svc")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := config.MustGet("AUTH_DATABASE_URL")
	if err := db.Migrate(dbURL, "migrations/auth"); err != nil {
		log.Error("migrations failed", "error", err)
		os.Exit(1)
	}
	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		log.Error("database connect failed", "error", err)
		os.Exit(1)
	}
	svc := auth.New(pool)

	httpSrv := httpserver.New("auth-svc", log, svc.Healthy)
	auth.MountHTTP(httpSrv.Router, svc)
	server := &http.Server{
		Addr:              ":" + config.Get("HTTP_PORT", "8080"),
		Handler:           httpSrv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	grpcServer := grpc.NewServer()
	authpb.RegisterAuthServiceServer(grpcServer, auth.NewGRPCServer(svc))
	lis, err := net.Listen("tcp", ":"+config.Get("GRPC_PORT", "9090"))
	if err != nil {
		log.Error("grpc listen failed", "error", err)
		os.Exit(1)
	}

	go func() {
		log.Info("auth-svc http listening", "addr", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http server failed", "error", err)
		}
	}()
	go func() {
		log.Info("auth-svc grpc listening", "addr", lis.Addr().String())
		if err := grpcServer.Serve(lis); err != nil {
			log.Error("grpc server failed", "error", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutdown signal received")
	grpcDone := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(grpcDone) }()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
	select {
	case <-grpcDone:
	case <-shutdownCtx.Done():
		grpcServer.Stop()
	}
	pool.Close()
	log.Info("auth-svc stopped")
}
