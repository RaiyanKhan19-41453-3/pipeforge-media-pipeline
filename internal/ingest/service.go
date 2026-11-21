package ingest

import (
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pipeforge/pipeforge/pkg/events"
	"github.com/pipeforge/pipeforge/pkg/outbox"
	"github.com/pipeforge/pipeforge/pkg/storage"
)

type Service struct {
	pool    *pgxpool.Pool
	storage *storage.Client
}

func New(pool *pgxpool.Pool, st *storage.Client) *Service {
	return &Service{pool: pool, storage: st}
}

func (s *Service) Healthy(ctx context.Context) error { return s.pool.Ping(ctx) }

// Upload stores the bytes in MinIO and, in ONE transaction, records the file
// and the outbox event. The relay publishes file.uploaded after commit.
func (s *Service) Upload(ctx context.Context, tenantID, filename, mime string, data []byte) (string, string, error) {
	fileID := uuid.NewString()
	clean := path.Base(strings.ReplaceAll(filename, "\\", "/"))
	if clean == "." || clean == "/" || clean == "" {
		clean = "upload"
	}
	objectKey := fmt.Sprintf("%s/%s/%s", tenantID, fileID, clean)

	if err := s.storage.Put(ctx, objectKey, data, mime); err != nil {
		return "", "", fmt.Errorf("store object: %w", err)
	}

	ev := events.New(events.FileUploaded, tenantID)
	ev.FileID = fileID
	ev.JobID = fileID // one job per file in this build
	ev.ObjectKey = objectKey
	ev.Filename = clean
	ev.MIME = mime
	ev.Size = int64(len(data))

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", "", err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx,
		`INSERT INTO files (id, tenant_id, object_key, filename, mime, size)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		fileID, tenantID, objectKey, clean, mime, len(data)); err != nil {
		return "", "", fmt.Errorf("insert file: %w", err)
	}
	if err := outbox.Insert(ctx, tx, events.FileUploaded, tenantID, ev); err != nil {
		return "", "", fmt.Errorf("insert outbox event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", "", fmt.Errorf("commit: %w", err)
	}
	return fileID, objectKey, nil
}
