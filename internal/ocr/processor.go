package ocr

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/storage"
)

type Processor struct {
	Storage *storage.Client
	DB      *pgxpool.Pool
	TmpDir  string
}

func (p *Processor) Process(ctx context.Context, ev events.Event) (events.Event, error) {
	dir, err := os.MkdirTemp(p.TmpDir, "pf-ocr-")
	if err != nil {
		return ev, err
	}
	defer os.RemoveAll(dir)

	ext := ".jpg"
	switch {
	case strings.HasPrefix(ev.MIME, "application/pdf"):
		ext = ".pdf"
	case strings.Contains(ev.MIME, "png"):
		ext = ".png"
	case strings.Contains(ev.MIME, "gif"):
		ext = ".gif"
	}
	input := filepath.Join(dir, "input"+ext)
	if err := p.Storage.DownloadTo(ctx, ev.ObjectKey, input); err != nil {
		return ev, fmt.Errorf("download source: %w", err)
	}

	toRead := input
	if ext == ".pdf" {
		page := filepath.Join(dir, "page")
		cmd := exec.CommandContext(ctx, "pdftoppm", "-f", "1", "-l", "1", "-png", "-r", "200", "-singlefile", input, page)
		if b, err := cmd.CombinedOutput(); err != nil {
			return ev, fmt.Errorf("pdftoppm: %v: %s", err, string(b))
		}
		toRead = page + ".png"
	}

	cmd := exec.CommandContext(ctx, "tesseract", toRead, "stdout", "-l", "eng", "--psm", "3")
	// Output() captures stdout only; tesseract writes profiling chatter to stderr.
	b, err := cmd.Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return ev, fmt.Errorf("tesseract: %v: %s", err, string(ee.Stderr))
		}
		return ev, err
	}
	text := strings.TrimSpace(string(b))

	_, err = p.DB.Exec(ctx,
		`INSERT INTO ocr_results (id, file_id, tenant_id, text_content)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (file_id) DO UPDATE SET text_content = EXCLUDED.text_content`,
		ev.FileID+"-"+ev.StageID, ev.FileID, ev.TenantID, text)
	if err != nil {
		return ev, fmt.Errorf("store ocr result: %w", err)
	}
	ev.TextRef = ev.FileID
	return ev, nil
}

func (p *Processor) Healthy(ctx context.Context) error { return p.DB.Ping(ctx) }
