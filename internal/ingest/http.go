package ingest

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"path/filepath"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/tenant"
)

func MountHTTP(r chi.Router, svc *Service, maxBytes int64) {
	r.Post("/v1/files", func(w http.ResponseWriter, req *http.Request) {
		// tenant.From also falls back to the X-Tenant-ID header for direct
		// service calls during local development.
		tenantID := tenant.From(req)
		if tenantID == "" {
			http.Error(w, `{"error":"no tenant"}`, http.StatusBadRequest)
			return
		}

		mr, err := req.MultipartReader()
		if err != nil {
			http.Error(w, `{"error":"expected multipart form"}`, http.StatusBadRequest)
			return
		}
		var part io.ReadCloser
		var filename, contentType string
		for {
			p, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				http.Error(w, `{"error":"bad multipart"}`, http.StatusBadRequest)
				return
			}
			if p.FormName() != "file" {
				p.Close()
				continue
			}
			filename = filepath.Base(p.FileName())
			if filename == "." || filename == "" {
				filename = "upload"
			}
			contentType = p.Header.Get("Content-Type")
			part = p
			break
		}
		if part == nil {
			http.Error(w, `{"error":"empty file part"}`, http.StatusBadRequest)
			return
		}
		defer part.Close()
		if contentType == "" || contentType == "application/octet-stream" {
			if guessed := mime.TypeByExtension(strings.ToLower(filepath.Ext(filename))); guessed != "" {
				contentType = guessed
			} else {
				contentType = "application/octet-stream"
			}
		}
		// Strip parameters (e.g. charset) for consistent routing decisions.
		if i := strings.IndexByte(contentType, ';'); i >= 0 {
			contentType = strings.TrimSpace(contentType[:i])
		}

		// Stream at most maxBytes+1 bytes; the extra byte signals oversize.
		body := io.LimitReader(part, maxBytes+1)
		fileID, objectKey, _, err := svc.UploadStream(req.Context(), tenantID, filename, contentType, body, maxBytes)
		if err != nil {
			code := http.StatusInternalServerError
			if errors.Is(err, ErrTooLarge) {
				code = http.StatusRequestEntityTooLarge
			} else if err.Error() == "empty upload" {
				code = http.StatusBadRequest
			}
			http.Error(w, `{"error":"`+err.Error()+`"}`, code)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"file_id":    fileID,
			"job_id":     fileID,
			"object_key": objectKey,
			"status":     "uploaded",
		})
	})
}
