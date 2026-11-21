CREATE TABLE usage (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    period TEXT NOT NULL,
    bytes_processed BIGINT NOT NULL DEFAULT 0,
    seconds_processed BIGINT NOT NULL DEFAULT 0,
    events BIGINT NOT NULL DEFAULT 0,
    UNIQUE(tenant_id, period)
);
