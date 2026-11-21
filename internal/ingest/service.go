package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/outbox"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/storage"
)

var ErrTooLarge = errors.New("file too large")

type Service struct {
	pool    *pgxpool.Pool
	storage *storage.Client
}

func New(pool *pgxpool.Pool, st *storage.Client) *Service {
	return &Service{pool: pool, storage: st}
}

func (s *Service) Healthy(ctx context.Context) error { return s.pool.Ping(ctx) }

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// UploadStream streams the multipart part straight to MinIO (size -1 lets
// minio-go use a transient multipart upload) and, in ONE transaction, records
// the file and the outbox event. The relay publishes file.uploaded after commit.
func (s *Service) UploadStream(ctx context.Context, tenantID, filename, mime string, r io.Reader, maxBytes int64) (string, string, int64, error) {
	fileID := uuid.NewString()
	clean := path.Base(strings.ReplaceAll(filename, "\\", "/"))
	if clean == "." || clean == "/" || clean == "" {
		clean = "upload"
	}
	objectKey := fmt.Sprintf("%s/%s/%s", tenantID, fileID, clean)

	cr := &countingReader{r: r}
	if err := s.storage.PutReader(ctx, objectKey, cr, -1, mime); err != nil {
		return "", "", 0, fmt.Errorf("store object: %w", err)
	}
	if cr.n == 0 {
		_ = s.storage.Remove(ctx, objectKey)
		return "", "", 0, errors.New("empty upload")
	}
	if cr.n > maxBytes {
		_ = s.storage.Remove(ctx, objectKey)
		return "", "", 0, ErrTooLarge
	}

	ev := events.New(events.FileUploaded, tenantID)
	ev.FileID = fileID
	ev.JobID = fileID // one job per file in this build
	ev.ObjectKey = objectKey
	ev.Filename = clean
	ev.MIME = mime
	ev.Size = cr.n

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		_ = s.storage.Remove(ctx, objectKey)
		return "", "", 0, err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx,
		`INSERT INTO files (id, tenant_id, object_key, filename, mime, size)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		fileID, tenantID, objectKey, clean, mime, cr.n); err != nil {
		return "", "", 0, fmt.Errorf("insert file: %w", err)
	}
	if err := outbox.Insert(ctx, tx, events.FileUploaded, tenantID, ev); err != nil {
		return "", "", 0, fmt.Errorf("insert outbox event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		_ = s.storage.Remove(ctx, objectKey)
		return "", "", 0, fmt.Errorf("commit: %w", err)
	}
	return fileID, objectKey, cr.n, nil
}
