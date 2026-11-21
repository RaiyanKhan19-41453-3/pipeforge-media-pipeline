// Package tenant carries the authenticated tenant id through request contexts.
// It is shared plumbing only — no service-private code lives here.
package tenant

import (
	"context"
	"net/http"
)

type ctxKey struct{}

func With(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKey{}, id)
}

// From reads the tenant id set by the gateway (or the X-Tenant-ID header when
// a service is called directly during local development).
func From(r *http.Request) string {
	if v, ok := r.Context().Value(ctxKey{}).(string); ok && v != "" {
		return v
	}
	return r.Header.Get("X-Tenant-ID")
}

func FromContext(ctx context.Context) string {
	v, _ := ctx.Value(ctxKey{}).(string)
	return v
}
