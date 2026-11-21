package webhooks

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
)

type Service struct {
	pool *pgxpool.Pool
	log  *slog.Logger
	client *http.Client
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "...(truncated)"
}

func New(pool *pgxpool.Pool, log *slog.Logger) *Service {
	return &Service{
		pool: pool, log: log,
		client: &http.Client{Timeout: 10 * time.Second},
	}
}

func (s *Service) Healthy(ctx context.Context) error { return s.pool.Ping(ctx) }

// Recover requeues deliveries interrupted mid-send by a crash or restart.
func (s *Service) Recover(ctx context.Context) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE deliveries SET status='failed', not_before=now()
		 WHERE status='sending'`)
	return err
}

func (s *Service) Register(ctx context.Context, tenantID, url, secret string) (string, error) {
	id := uuid.NewString()
	_, err := s.pool.Exec(ctx,
		`INSERT INTO endpoints (id, tenant_id, url, secret) VALUES ($1,$2,$3,$4)`,
		id, tenantID, url, secret)
	return id, err
}

// HandleEvent fans one Kafka event out to a delivery row per tenant endpoint.
func (s *Service) HandleEvent(ctx context.Context, ev events.Event) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	rows, err := s.pool.Query(ctx, `SELECT id, url, secret FROM endpoints WHERE tenant_id=$1`, ev.TenantID)
	if err != nil {
		return err
	}
	type endpoint struct{ id, url, secret string }
	var endpoints []endpoint
	for rows.Next() {
		var e endpoint
		if err := rows.Scan(&e.id, &e.url, &e.secret); err != nil {
			rows.Close()
			return err
		}
		endpoints = append(endpoints, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, e := range endpoints {
		_, err := s.pool.Exec(ctx,
			`INSERT INTO deliveries (id, event_id, tenant_id, endpoint_id, url, secret, payload)
			 VALUES ($1,$2,$3,$4,$5,$6,$7)
			 ON CONFLICT (endpoint_id, event_id) DO NOTHING`,
			uuid.NewString(), ev.EventID, ev.TenantID, e.id, e.url, e.secret, payload)
		if err != nil {
			return err
		}
	}
	return nil
}

// Dispatch sends due deliveries and applies exponential backoff (max 5 tries).
func (s *Service) Dispatch(ctx context.Context) error {
	// Claim deliveries inside a transaction so a second dispatcher replica
	// cannot pick up the same rows (SKIP LOCKED is only held inside a tx).
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx,
		`SELECT id, url, secret, payload, attempt FROM deliveries
		 WHERE (status IN ('pending','failed') AND not_before <= now())
		    OR (status='sending' AND not_before < now() - interval '60 seconds')
		 ORDER BY not_before LIMIT 50 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return err
	}
	type job struct {
		id, url, secret string
		payload         []byte
		attempt         int
	}
	var jobs []job
	for rows.Next() {
		var j job
		if err := rows.Scan(&j.id, &j.url, &j.secret, &j.payload, &j.attempt); err != nil {
			rows.Close()
			return err
		}
		jobs = append(jobs, j)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(jobs) > 0 {
		ids := make([]string, 0, len(jobs))
		for _, j := range jobs {
			ids = append(ids, j.id)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE deliveries SET status='sending'
			 WHERE id=ANY($1) AND status IN ('pending','failed','sending')`, ids); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}

	for _, j := range jobs {
		status, err := s.post(ctx, j.url, j.secret, j.payload)
		if err != nil {
			next := j.attempt + 1
			if next >= 5 {
				if _, dbErr := s.pool.Exec(ctx,
					`UPDATE deliveries SET status='dead', attempt=$1, last_error=$2 WHERE id=$3`,
					next, truncate(err.Error(), 2000), j.id); dbErr != nil {
					return fmt.Errorf("mark webhook dead: %w", dbErr)
				}
				s.log.Warn("webhook dead-lettered", "id", j.id, "error", err)
			} else {
				delay := time.Duration(1<<uint(next-1)) * time.Second
				if _, dbErr := s.pool.Exec(ctx,
					`UPDATE deliveries SET status='failed', attempt=$1, not_before=$2, last_error=$3 WHERE id=$4`,
					next, time.Now().Add(delay), truncate(err.Error(), 2000), j.id); dbErr != nil {
					return fmt.Errorf("reschedule webhook: %w", dbErr)
				}
			}
			continue
		}
		if _, dbErr := s.pool.Exec(ctx,
			`UPDATE deliveries SET status='delivered', attempt=attempt+1 WHERE id=$1`, j.id); dbErr != nil {
			return fmt.Errorf("mark webhook delivered: %w", dbErr)
		}
		s.log.Info("webhook delivered", "id", j.id, "http_status", status)
	}
	return nil
}

func (s *Service) post(ctx context.Context, url, secret string, payload []byte) (int, error) {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Pipeforge-Signature", sig)
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}

func (s *Service) RunDispatcher(ctx context.Context, interval time.Duration) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := s.Dispatch(ctx); err != nil {
				s.log.Warn("webhook dispatch failed", "error", err)
			}
		}
	}
}
