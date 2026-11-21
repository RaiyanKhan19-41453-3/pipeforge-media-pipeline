// Package httpserver gives every service identical /healthz, /readyz and
// /metrics endpoints plus request logging and a Prometheus registry.
package httpserver

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/logging"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

type Server struct {
	Router *chi.Mux
	Reg    *prometheus.Registry
	log    *slog.Logger
	ready  func(context.Context) error
}

func New(service string, log *slog.Logger, ready func(context.Context) error) *Server {
	reg := metrics.NewRegistry(service)
	r := chi.NewRouter()
	r.Use(logging.Middleware(log))
	s := &Server{Router: r, Reg: reg, log: log, ready: ready}
	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	r.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if s.ready != nil {
			if err := s.ready(r.Context()); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})
	r.Handle("/metrics", metrics.Handler(reg))
	return s
}

func (s *Server) Handler() http.Handler { return s.Router }

func (s *Server) Counter(name, help string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, []string{"status"})
	s.Reg.MustRegister(c)
	return c
}
