package billing

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
)

func MountHTTP(r chi.Router, svc *Service) {
	r.Get("/v1/usage", func(w http.ResponseWriter, req *http.Request) {
		// The gateway injects the authenticated tenant; never accept a
		// caller-supplied tenant id from the query string.
		tenantID := req.Header.Get("X-Tenant-ID")
		usage, err := svc.List(req.Context(), tenantID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"usage": usage})
	})
}
