package router

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pipeforge/pipeforge/pkg/events"
	"github.com/pipeforge/pipeforge/pkg/outbox"
)

type Service struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Service { return &Service{pool: pool} }

func (s *Service) Healthy(ctx context.Context) error { return s.pool.Ping(ctx) }

// HandleFileUpload creates the job and its stage rows, then emits one
// <stage>.requested event per stage — all in a single transaction.
func (s *Service) HandleFileUpload(ctx context.Context, ev events.Event) error {
	stages := StagesFor(ev.MIME)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx,
		`INSERT INTO jobs (id, tenant_id, file_id, object_key, mime)
		 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (id) DO NOTHING`,
		ev.JobID, ev.TenantID, ev.FileID, ev.ObjectKey, ev.MIME)
	if err != nil {
		return fmt.Errorf("insert job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil // duplicate file.uploaded: already processed
	}

	for _, stage := range stages {
		stageID := uuid.NewString()
		if _, err := tx.Exec(ctx,
			`INSERT INTO stages (id, job_id, file_id, tenant_id, stage, object_key)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			stageID, ev.JobID, ev.FileID, ev.TenantID, stage, ev.ObjectKey); err != nil {
			return fmt.Errorf("insert stage %s: %w", stage, err)
		}
		req := events.New(RequestedTopic(stage), ev.TenantID)
		req.FileID = ev.FileID
		req.JobID = ev.JobID
		req.StageID = stageID
		req.Stage = stage
		req.ObjectKey = ev.ObjectKey
		req.MIME = ev.MIME
		req.Size = ev.Size
		req.Attempt = 1
		if err := outbox.Insert(ctx, tx, RequestedTopic(stage), ev.FileID, req); err != nil {
			return fmt.Errorf("insert requested event: %w", err)
		}
	}
	return tx.Commit(ctx)
}

// HandleStageCompleted marks a stage done and, when the last stage finishes,
// emits job.completed via the outbox.
func (s *Service) HandleStageCompleted(ctx context.Context, ev events.Event) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx,
		`UPDATE stages SET status='completed', updated_at=now()
		 WHERE id=$1 AND status<>'completed'`, ev.StageID)
	if err != nil {
		return fmt.Errorf("update stage: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil // duplicate completion
	}

	var remaining int
	if err := tx.QueryRow(ctx,
		`SELECT count(*) FROM stages WHERE job_id=$1 AND status<>'completed'`, ev.JobID).
		Scan(&remaining); err != nil {
		return err
	}
	if remaining > 0 {
		return tx.Commit(ctx)
	}

	tag, err = tx.Exec(ctx,
		`UPDATE jobs SET status='completed', completed_at=now()
		 WHERE id=$1 AND status<>'completed'`, ev.JobID)
	if err != nil {
		return fmt.Errorf("complete job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return tx.Commit(ctx)
	}

	done := events.New(events.JobCompleted, ev.TenantID)
	done.FileID = ev.FileID
	done.JobID = ev.JobID
	if err := outbox.Insert(ctx, tx, events.JobCompleted, ev.JobID, done); err != nil {
		return fmt.Errorf("insert job.completed: %w", err)
	}
	return tx.Commit(ctx)
}

// HandleStageFailure records failed attempts on the stage row.
func (s *Service) HandleStageFailure(ctx context.Context, ev events.Event, status string) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE stages SET status=$1, attempt=$2, error=$3, updated_at=now()
		 WHERE id=$4`, status, ev.Attempt, ev.Error, ev.StageID)
	return err
}
