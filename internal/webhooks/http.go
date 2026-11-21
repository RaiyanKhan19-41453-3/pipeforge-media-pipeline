package webhooks

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
)

func MountHTTP(r chi.Router, svc *Service) {
	r.Post("/v1/webhooks", func(w http.ResponseWriter, req *http.Request) {
		tenantID := req.Header.Get("X-Tenant-ID")
		if tenantID == "" {
			tenantID = req.URL.Query().Get("tenant_id")
		}
		var in struct {
			TenantID string `json:"tenant_id"`
			URL      string `json:"url"`
			Secret   string `json:"secret"`
		}
		_ = json.NewDecoder(req.Body).Decode(&in)
		if in.TenantID != "" {
			tenantID = in.TenantID
		}
		if tenantID == "" || in.URL == "" {
			http.Error(w, `{"error":"tenant_id and url required"}`, http.StatusBadRequest)
			return
		}
		if in.Secret == "" {
			in.Secret = "pf-webhook-secret"
		}
		id, err := svc.Register(req.Context(), tenantID, in.URL, in.Secret)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{"id": id, "url": in.URL})
	})
}
