package auth

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
)

func MountHTTP(r chi.Router, svc *Service) {
	r.Post("/v1/tenants", func(w http.ResponseWriter, req *http.Request) {
		var in struct{ Name string `json:"name"` }
		if err := json.NewDecoder(req.Body).Decode(&in); err != nil || in.Name == "" {
			http.Error(w, "name required", http.StatusBadRequest)
			return
		}
		id, err := svc.CreateTenant(req.Context(), in.Name)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]string{"id": id, "name": in.Name})
	})

	r.Post("/v1/keys", func(w http.ResponseWriter, req *http.Request) {
		var in struct {
			TenantID string `json:"tenant_id"`
			Name     string `json:"name"`
		}
		if err := json.NewDecoder(req.Body).Decode(&in); err != nil || in.TenantID == "" {
			http.Error(w, "tenant_id required", http.StatusBadRequest)
			return
		}
		id, key, err := svc.CreateAPIKey(req.Context(), in.TenantID, in.Name)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]string{"id": id, "key": key})
	})

	r.Delete("/v1/keys/{id}", func(w http.ResponseWriter, req *http.Request) {
		if err := svc.RevokeAPIKey(req.Context(), chi.URLParam(req, "id")); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
