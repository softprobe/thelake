CREATE TABLE IF NOT EXISTS "{{schema_ident}}".softprobe_catalog_metadata (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
