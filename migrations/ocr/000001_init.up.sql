CREATE TABLE ocr_results (
    id TEXT PRIMARY KEY,
    file_id TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL,
    text_content TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
