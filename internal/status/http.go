package status

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
)

func tenant(r *http.Request) string {
	if t := r.Header.Get("X-Tenant-ID"); t != "" {
		return t
	}
	return r.URL.Query().Get("tenant_id")
}

func MountHTTP(r chi.Router, svc *Service) {
	r.Get("/v1/jobs", func(w http.ResponseWriter, req *http.Request) {
		jobs, err := svc.ListJobs(req.Context(), tenant(req))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
	})
	r.Get("/v1/jobs/{id}", func(w http.ResponseWriter, req *http.Request) {
		job, err := svc.GetJob(req.Context(), chi.URLParam(req, "id"))
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, job)
	})
	r.Get("/v1/files/{id}", func(w http.ResponseWriter, req *http.Request) {
		f, err := svc.GetFile(req.Context(), chi.URLParam(req, "id"))
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, f)
	})
}

func writeError(w http.ResponseWriter, err error) {
	http.Error(w, `{"error":"`+err.Error()+`"}`, http.StatusNotFound)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
