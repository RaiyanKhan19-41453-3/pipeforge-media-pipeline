package ingest

import (
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"path/filepath"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/pipeforge/pipeforge/internal/gateway"
)

func MountHTTP(r chi.Router, svc *Service, maxBytes int64) {
	r.Post("/v1/files", func(w http.ResponseWriter, req *http.Request) {
		tenantID := gateway.TenantID(req)
		if tenantID == "" {
			// The service can also be called directly in local dev.
			tenantID = req.Header.Get("X-Tenant-ID")
		}
		if tenantID == "" {
			http.Error(w, `{"error":"no tenant"}`, http.StatusBadRequest)
			return
		}

		mr, err := req.MultipartReader()
		if err != nil {
			http.Error(w, `{"error":"expected multipart form"}`, http.StatusBadRequest)
			return
		}
		var data []byte
		var filename, contentType string
		for {
			part, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				http.Error(w, `{"error":"bad multipart"}`, http.StatusBadRequest)
				return
			}
			if part.FormName() != "file" {
				part.Close()
				continue
			}
			filename = filepath.Base(part.FileName())
			if filename == "." || filename == "" {
				filename = "upload"
			}
			contentType = part.Header.Get("Content-Type")
			buf, err := io.ReadAll(io.LimitReader(part, maxBytes+1))
			part.Close()
			if err != nil {
				http.Error(w, `{"error":"read upload"}`, http.StatusBadRequest)
				return
			}
			if int64(len(buf)) > maxBytes {
				http.Error(w, `{"error":"file too large"}`, http.StatusRequestEntityTooLarge)
				return
			}
			data = buf
			break
		}
		if len(data) == 0 {
			http.Error(w, `{"error":"empty file part"}`, http.StatusBadRequest)
			return
		}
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

		fileID, objectKey, err := svc.Upload(req.Context(), tenantID, filename, contentType, data)
		if err != nil {
			http.Error(w, `{"error":"`+err.Error()+`"}`, http.StatusInternalServerError)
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
