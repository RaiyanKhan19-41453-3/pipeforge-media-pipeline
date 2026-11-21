// Package events defines the Kafka message envelope shared by all services.
// Only small metadata travels on Kafka; large payloads (files, OCR text) stay
// in object storage / service-owned databases and are referenced by key.
package events

import (
	"time"

	"github.com/google/uuid"
)

const (
	FileUploaded     = "file.uploaded"
	ThumbnailReq     = "thumbnail.requested"
	OCRReq           = "ocr.requested"
	TranscodeReq     = "transcode.requested"
	StageCompleted   = "stage.completed"
	StageFailed      = "stage.failed"
	StageRetry       = "stage.retry"
	StageDLQ         = "stage.dlq"
	JobCompleted     = "job.completed"
)

// Event is the single envelope used for every topic. Optional fields are
// omitted from JSON when empty to keep messages small.
type Event struct {
	EventID    string   `json:"event_id"`
	Type       string   `json:"type"`
	TenantID   string   `json:"tenant_id"`
	FileID     string   `json:"file_id,omitempty"`
	JobID      string   `json:"job_id,omitempty"`
	StageID    string   `json:"stage_id,omitempty"`
	Stage      string   `json:"stage,omitempty"`
	Attempt    int      `json:"attempt,omitempty"`
	ObjectKey  string   `json:"object_key,omitempty"`
	Filename   string   `json:"filename,omitempty"`
	MIME       string   `json:"mime,omitempty"`
	Size       int64    `json:"size,omitempty"`
	DurationSec float64 `json:"duration_sec,omitempty"`
	TextRef    string   `json:"text_ref,omitempty"`
	Artifacts  []string `json:"artifacts,omitempty"`
	NotBefore  int64    `json:"not_before,omitempty"` // unix nanos; used by stage.retry
	Error      string   `json:"error,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
}

func New(typ, tenantID string) Event {
	return Event{
		EventID:   uuid.NewString(),
		Type:      typ,
		TenantID:  tenantID,
		Timestamp: time.Now().UTC(),
	}
}

// AllTopics lists every topic in the system (used by kafka-doctor / init).
func AllTopics() []string {
	return []string{
		FileUploaded,
		ThumbnailReq, OCRReq, TranscodeReq,
		StageCompleted, StageFailed, StageRetry, StageDLQ,
		JobCompleted,
	}
}
