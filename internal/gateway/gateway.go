package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/pipeforge/pipeforge/pkg/authclient"
	"github.com/redis/go-redis/v9"
)

type Config struct {
	AuthClient *authclient.Client
	Redis      *redis.Client
	IngestURL  string
	StatusURL  string
	RateLimit  int
	Log        *slog.Logger
}

type ctxKey struct{}

func TenantID(r *http.Request) string {
	v, _ := r.Context().Value(ctxKey{}).(string)
	return v
}

func NewRouter(cfg Config) chi.Router {
	r := chi.NewRouter()
	r.Use(cfg.authMiddleware)
	r.Use(cfg.rateLimitMiddleware)

	ingest := proxy(cfg.IngestURL, true)
	status := proxy(cfg.StatusURL, true)

	// Ingest owns uploads; status owns the read side.
	r.Post("/v1/files", ingest.ServeHTTP)
	r.Get("/v1/files/{id}", status.ServeHTTP)
	r.Get("/v1/jobs", status.ServeHTTP)
	r.Get("/v1/jobs/{id}", status.ServeHTTP)
	return r
}

func proxy(rawURL string, injectTenant bool) *httputil.ReverseProxy {
	u, err := url.Parse(rawURL)
	if err != nil {
		panic("bad proxy url: " + rawURL)
	}
	p := httputil.NewSingleHostReverseProxy(u)
	if injectTenant {
		orig := p.Director
		p.Director = func(req *http.Request) {
			orig(req)
			if tenant := TenantID(req); tenant != "" {
				req.Header.Set("X-Tenant-ID", tenant)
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
			next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, ctxKey{}, tenantID)))
			return
		}

		verifiedTenant, ok, err := c.AuthClient.Verify(ctx, key)
		if err != nil || !ok {
			c.Log.Warn("rejected api key", "error", err)
			http.Error(w, `{"error":"invalid api key"}`, http.StatusUnauthorized)
			return
		}
		_ = c.Redis.Set(ctx, cacheKey, verifiedTenant, 5*time.Minute)
		next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, ctxKey{}, verifiedTenant)))
	})
}

func (c Config) rateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant := TenantID(r)
		if tenant == "" || c.RateLimit <= 0 {
			next.ServeHTTP(w, r)
			return
		}
		bucket := "pf:rl:" + tenant + ":" + strconv.FormatInt(time.Now().Unix()/60, 10)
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
