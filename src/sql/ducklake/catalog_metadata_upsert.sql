SELECT * FROM postgres_execute(
    '{{alias}}',
    'CREATE SCHEMA IF NOT EXISTS "{{schema_ident}}"'
);
SELECT * FROM postgres_execute(
    '{{alias}}',
    'CREATE TABLE IF NOT EXISTS "{{schema_ident}}".softprobe_catalog_metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())'
);
SELECT * FROM postgres_execute(
    '{{alias}}',
    'INSERT INTO "{{schema_ident}}".softprobe_catalog_metadata (key, value, updated_at) VALUES (''{{marker_key}}'', ''{{marker_value}}'', NOW()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()'
);
