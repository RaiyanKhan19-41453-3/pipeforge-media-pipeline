CREATE TABLE tenants (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES tenants(id),
    name TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    revoked BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_api_keys_tenant ON api_keys(tenant_id);

-- Demo bootstrap credentials for local development / integration tests.
-- API key (plaintext, shown once): pf_demo_key_123
INSERT INTO tenants (id, name) VALUES ('demo-tenant', 'Demo Tenant');
INSERT INTO api_keys (id, tenant_id, name, key_hash)
VALUES ('demo-key', 'demo-tenant', 'demo',
        '3bf5ebd7dd420a571e277f451e68b75391a198a295833da7056625744bee72e9');
