package gateway

import (
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/authclient"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/tenant"
	"github.com/redis/go-redis/v9"
)

type Config struct {
	AuthClient *authclient.Client
	Redis      *redis.Client
	IngestURL  string
	StatusURL  string
	WebhookURL string
	BillingURL  string
	RateLimit   int
	AuthCacheTTL time.Duration
	Log         *slog.Logger
}

func NewRouter(cfg Config) chi.Router {
	r := chi.NewRouter()
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			// Never let a caller choose its tenant; only the gateway does.
			req.Header.Del("X-Tenant-ID")
			next.ServeHTTP(w, req)
		})
	})
	r.Use(cfg.authMiddleware)
	r.Use(cfg.rateLimitMiddleware)

	ingest := proxy(cfg.IngestURL, true)
	status := proxy(cfg.StatusURL, true)
	webhook := proxy(cfg.WebhookURL, true)
	billing := proxy(cfg.BillingURL, true)

	// Everything passes through the key-checking edge; X-Tenant-ID is injected
	// so downstream services never trust a caller-supplied tenant id.
	r.Post("/v1/files", ingest.ServeHTTP)
	r.Get("/v1/files/{id}", status.ServeHTTP)
	r.Get("/v1/jobs", status.ServeHTTP)
	r.Get("/v1/jobs/{id}", status.ServeHTTP)
	r.Post("/v1/webhooks", webhook.ServeHTTP)
	r.Get("/v1/usage", billing.ServeHTTP)
	return r
}

func proxy(rawURL string, injectTenant bool) *httputil.ReverseProxy {
	u, err := url.Parse(rawURL)
	if err != nil {
		panic("bad proxy url: " + rawURL)
	}
	p := httputil.NewSingleHostReverseProxy(u)
	p.Transport = &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
	}
	if injectTenant {
		orig := p.Director
		p.Director = func(req *http.Request) {
			orig(req)
			if id := tenant.From(req); id != "" {
				req.Header.Set("X-Tenant-ID", id)
			}
		}
	}
	return p
}

func apiKey(r *http.Request) string {
	if k := r.Header.Get("X-API-Key"); k != "" {
		return k
	}
	if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
		return strings.TrimPrefix(h, "Bearer ")
	}
	return ""
}

func (c Config) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := apiKey(r)
		if key == "" {
			http.Error(w, `{"error":"missing api key"}`, http.StatusUnauthorized)
			return
		}
		sum := sha256.Sum256([]byte(key))
		cacheKey := "pf:auth:" + hex.EncodeToString(sum[:])
		ctx := r.Context()

		tenantID, err := c.Redis.Get(ctx, cacheKey).Result()
		if err == nil && tenantID != "" {
			next.ServeHTTP(w, r.WithContext(tenant.With(ctx, tenantID)))
			return
		}

		verifiedTenant, ok, err := c.AuthClient.Verify(ctx, key)
		if err != nil {
			c.Log.Error("auth service unavailable", "error", err)
			http.Error(w, `{"error":"auth unavailable"}`, http.StatusServiceUnavailable)
			return
		}
		if !ok {
			c.Log.Warn("rejected api key")
			http.Error(w, `{"error":"invalid api key"}`, http.StatusUnauthorized)
			return
		}
		ttl := c.AuthCacheTTL
		if ttl <= 0 {
			ttl = 5 * time.Minute
		}
		_ = c.Redis.Set(ctx, cacheKey, verifiedTenant, ttl)
		next.ServeHTTP(w, r.WithContext(tenant.With(ctx, verifiedTenant)))
	})
}

func (c Config) rateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := tenant.From(r)
		if id == "" || c.RateLimit <= 0 {
			next.ServeHTTP(w, r)
			return
		}
		bucket := "pf:rl:" + id + ":" + strconv.FormatInt(time.Now().Unix()/60, 10)
		ctx := r.Context()
		n, err := c.Redis.Incr(ctx, bucket).Result()
		if err == nil {
			if n == 1 {
				_ = c.Redis.Expire(ctx, bucket, 70*time.Second)
			}
			if n > int64(c.RateLimit) {
				w.Header().Set("Retry-After", "60")
				http.Error(w, `{"error":"rate limit exceeded"}`, http.StatusTooManyRequests)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
