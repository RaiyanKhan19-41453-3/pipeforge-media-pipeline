package webhooks

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/tenant"
)

func MountHTTP(r chi.Router, svc *Service) {
	r.Post("/v1/webhooks", func(w http.ResponseWriter, req *http.Request) {
		// The tenant is always the authenticated one injected by the gateway;
		// never trust a tenant_id supplied by the caller.
		tenantID := tenant.From(req)
		var in struct {
			URL    string `json:"url"`
			Secret string `json:"secret"`
		}
		_ = json.NewDecoder(req.Body).Decode(&in)
		if tenantID == "" || in.URL == "" || in.Secret == "" {
			http.Error(w, `{"error":"tenant_id, url and secret are required"}`, http.StatusBadRequest)
			return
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
