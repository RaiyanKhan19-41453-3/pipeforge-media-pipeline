package status

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
)

type Service struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Service { return &Service{pool: pool} }

func (s *Service) Healthy(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Service) HandleFileUpload(ctx context.Context, ev events.Event) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// Advisory lock works even before the job row exists, serializing this
	// handler with the requested/completed handlers for the same job.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1)::bigint)`, ev.JobID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO files (id, tenant_id, filename, mime, size, object_key, status)
		 VALUES ($1,$2,$3,$4,$5,$6,'uploaded')
		 ON CONFLICT (id) DO NOTHING`,
		ev.FileID, ev.TenantID, ev.Filename, ev.MIME, ev.Size, ev.ObjectKey); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx,
		`INSERT INTO jobs (id, tenant_id, file_id, status) VALUES ($1,$2,$3,'uploaded')
		 ON CONFLICT (id) DO NOTHING`, ev.JobID, ev.TenantID, ev.FileID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		// Stage events may have been processed before file.uploaded; reconcile
		// counters from whatever stage rows already exist.
		if _, err := tx.Exec(ctx,
			`UPDATE jobs SET
			   stages_total = (SELECT count(*) FROM stages WHERE job_id=$1),
			   stages_done = (SELECT count(*) FROM stages WHERE job_id=$1 AND status='completed')
			 WHERE id=$1`, ev.JobID); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *Service) HandleRequested(ctx context.Context, ev events.Event) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1)::bigint)`, ev.JobID); err != nil {
		return err
	}
	// Lock order must match HandleStageCompleted (job row first, then stage
	// row) or concurrent requested/completed events can deadlock.
	var dummy string
	_ = tx.QueryRow(ctx, `SELECT id FROM jobs WHERE id=$1 FOR UPDATE`, ev.JobID).Scan(&dummy)
	tag, err := tx.Exec(ctx,
		`INSERT INTO stages (id, job_id, file_id, stage, status)
		 VALUES ($1,$2,$3,$4,'pending') ON CONFLICT (id) DO NOTHING`,
		ev.StageID, ev.JobID, ev.FileID, ev.Stage)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		if _, err := tx.Exec(ctx,
			`UPDATE jobs SET stages_total = stages_total + 1 WHERE id=$1`, ev.JobID); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *Service) HandleStageCompleted(ctx context.Context, ev events.Event) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	// stage.completed can arrive before <stage>.requested (different topics).
	// Serialize with the other handlers via an advisory lock, then lock the
	// job row and upsert the stage so counters stay correct either way.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1)::bigint)`, ev.JobID); err != nil {
		return err
	}
	var dummy string
	_ = tx.QueryRow(ctx, `SELECT id FROM jobs WHERE id=$1 FOR UPDATE`, ev.JobID).Scan(&dummy)
	var stageExists bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM stages WHERE id=$1)`, ev.StageID).Scan(&stageExists); err != nil {
		return err
	}
	artifacts, _ := json.Marshal(ev.Artifacts)
	tag, err := tx.Exec(ctx,
		`INSERT INTO stages (id, job_id, file_id, stage, status, artifacts, updated_at)
		 VALUES ($1,$2,$3,$4,'completed',$5,now())
		 ON CONFLICT (id) DO UPDATE SET status='completed', artifacts=EXCLUDED.artifacts, updated_at=now()
		 WHERE stages.status <> 'completed'`,
		ev.StageID, ev.JobID, ev.FileID, ev.Stage, artifacts)
	if err != nil {
		return err
	}
	if !stageExists {
		if _, err := tx.Exec(ctx,
			`UPDATE jobs SET stages_total=stages_total+1 WHERE id=$1`, ev.JobID); err != nil {
			return err
		}
	}
	if tag.RowsAffected() > 0 {
		if _, err := tx.Exec(ctx,
			`UPDATE jobs SET status='processing', stages_done=stages_done+1
			 WHERE id=$1 AND status NOT IN ('completed','failed')`, ev.JobID); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *Service) HandleStageFailure(ctx context.Context, ev events.Event, status string) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO stages (id, job_id, file_id, stage, status, attempt, error, updated_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,now())
		 ON CONFLICT (id) DO UPDATE SET status=EXCLUDED.status, attempt=EXCLUDED.attempt,
		   error=EXCLUDED.error, updated_at=now()
		 WHERE stages.status <> 'dead'`,
		ev.StageID, ev.JobID, ev.FileID, ev.Stage, status, ev.Attempt, ev.Error)
	return err
}

func (s *Service) HandleJobCompleted(ctx context.Context, ev events.Event) error {
	status := "completed"
	if ev.Error != "" {
		status = "failed"
	}
	_, err := s.pool.Exec(ctx,
		`UPDATE jobs SET status=$1, completed_at=now() WHERE id=$2`, status, ev.JobID)
	return err
}

// --- queries ---------------------------------------------------------------

type Job struct {
	ID          string  `json:"id"`
	TenantID    string  `json:"tenant_id"`
	FileID      string  `json:"file_id"`
	Status      string  `json:"status"`
	StagesTotal int     `json:"stages_total"`
	StagesDone  int     `json:"stages_done"`
	CreatedAt   string  `json:"created_at"`
	CompletedAt *string `json:"completed_at,omitempty"`
}

type Stage struct {
	ID       string   `json:"id"`
	Stage    string   `json:"stage"`
	Status   string   `json:"status"`
	Attempt  int      `json:"attempt"`
	Error    *string  `json:"error,omitempty"`
	Artifacts []string `json:"artifacts,omitempty"`
}

type JobDetail struct {
	Job
	Stages []Stage `json:"stages"`
}

func (s *Service) ListJobs(ctx context.Context, tenantID string) ([]Job, error) {
	q := `SELECT id, tenant_id, file_id, status, stages_total, stages_done,
	             to_char(created_at,'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
	             to_char(completed_at,'YYYY-MM-DD"T"HH24:MI:SS"Z"')
	      FROM jobs`
	args := []any{}
	if tenantID != "" {
		q += ` WHERE tenant_id=$1`
		args = append(args, tenantID)
	}
	q += ` ORDER BY created_at DESC LIMIT 100`
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Job{}
	for rows.Next() {
		var j Job
		var completed *string
		if err := rows.Scan(&j.ID, &j.TenantID, &j.FileID, &j.Status,
			&j.StagesTotal, &j.StagesDone, &j.CreatedAt, &completed); err != nil {
			return nil, err
		}
		j.CompletedAt = completed
		out = append(out, j)
	}
	return out, rows.Err()
}

func (s *Service) GetJob(ctx context.Context, id, tenantID string) (*JobDetail, error) {
	j := &JobDetail{}
	var completed *string
	q := `SELECT id, tenant_id, file_id, status, stages_total, stages_done,
		        to_char(created_at,'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
		        to_char(completed_at,'YYYY-MM-DD"T"HH24:MI:SS"Z"')
		 FROM jobs WHERE id=$1`
	args := []any{id}
	if tenantID != "" {
		q += ` AND tenant_id=$2`
		args = append(args, tenantID)
	}
	err := s.pool.QueryRow(ctx, q, args...).
		Scan(&j.ID, &j.TenantID, &j.FileID, &j.Status, &j.StagesTotal,
			&j.StagesDone, &j.CreatedAt, &completed)
	if err != nil {
		return nil, err
	}
	j.CompletedAt = completed
	j.Stages = []Stage{}
	rows, err := s.pool.Query(ctx,
		`SELECT id, stage, status, attempt, error, artifacts FROM stages WHERE job_id=$1 ORDER BY stage`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var st Stage
		var e *string
		var raw []byte
		if err := rows.Scan(&st.ID, &st.Stage, &st.Status, &st.Attempt, &e, &raw); err != nil {
			return nil, err
		}
		st.Error = e
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &st.Artifacts)
		}
		j.Stages = append(j.Stages, st)
	}
	return j, rows.Err()
}

type FileView struct {
	ID        string `json:"id"`
	TenantID  string `json:"tenant_id"`
	Filename  string `json:"filename"`
	MIME      string `json:"mime"`
	Size      int64  `json:"size"`
	ObjectKey string `json:"object_key"`
	Status    string `json:"status"`
}

func (s *Service) GetFile(ctx context.Context, id, tenantID string) (*FileView, error) {
	f := &FileView{}
	q := `SELECT id, tenant_id, filename, mime, size, object_key, status FROM files WHERE id=$1`
	args := []any{id}
	if tenantID != "" {
		q += ` AND tenant_id=$2`
		args = append(args, tenantID)
	}
	err := s.pool.QueryRow(ctx, q, args...).
		Scan(&f.ID, &f.TenantID, &f.Filename, &f.MIME, &f.Size, &f.ObjectKey, &f.Status)
	if err != nil {
		return nil, fmt.Errorf("file not found: %w", err)
	}
	return f, nil
}
