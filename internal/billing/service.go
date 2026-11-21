package billing

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
)

type Service struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Service { return &Service{pool: pool} }

func (s *Service) Healthy(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Service) HandleStageCompleted(ctx context.Context, ev events.Event) error {
	ts := ev.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	period := ts.UTC().Format("2006-01")

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	// A redelivered stage.completed must not be metered twice.
	tag, err := tx.Exec(ctx,
		`INSERT INTO metered_events (event_id, tenant_id) VALUES ($1, $2)
		 ON CONFLICT (event_id) DO NOTHING`, ev.EventID, ev.TenantID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return nil
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO usage (tenant_id, period, bytes_processed, seconds_processed, events)
		 VALUES ($1,$2,$3,$4,1)
		 ON CONFLICT (tenant_id, period) DO UPDATE SET
		   bytes_processed = usage.bytes_processed + EXCLUDED.bytes_processed,
		   seconds_processed = usage.seconds_processed + EXCLUDED.seconds_processed,
		   events = usage.events + 1`,
		ev.TenantID, period, ev.Size, int64(ev.DurationSec))
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type Usage struct {
	TenantID        string `json:"tenant_id"`
	Period          string `json:"period"`
	BytesProcessed  int64  `json:"bytes_processed"`
	SecondsProcessed int64 `json:"seconds_processed"`
	Events          int64  `json:"events"`
}

func (s *Service) List(ctx context.Context, tenantID string) ([]Usage, error) {
	q := `SELECT tenant_id, period, bytes_processed, seconds_processed, events FROM usage`
	args := []any{}
	if tenantID != "" {
		q += ` WHERE tenant_id=$1`
		args = append(args, tenantID)
	}
	q += ` ORDER BY period DESC`
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Usage{}
	for rows.Next() {
		var u Usage
		if err := rows.Scan(&u.TenantID, &u.Period, &u.BytesProcessed, &u.SecondsProcessed, &u.Events); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}
