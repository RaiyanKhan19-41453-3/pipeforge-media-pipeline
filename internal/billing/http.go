package billing

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
)

func MountHTTP(r chi.Router, svc *Service) {
	r.Get("/v1/usage", func(w http.ResponseWriter, req *http.Request) {
		tenantID := req.Header.Get("X-Tenant-ID")
		if tenantID == "" {
			tenantID = req.URL.Query().Get("tenant_id")
		}
		usage, err := svc.List(req.Context(), tenantID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"usage": usage})
	})
}
