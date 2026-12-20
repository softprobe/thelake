CREATE TABLE IF NOT EXISTS softprobe_catalog_metadata (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL,
  updated_at_ms INTEGER NOT NULL
);
INSERT OR REPLACE INTO softprobe_catalog_metadata (key, value, updated_at_ms)
VALUES ('softprobe_schema_version', 'telemetry.v1', 0);
