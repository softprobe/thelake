CREATE TABLE IF NOT EXISTS softprobe_catalog_metadata (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL,
  updated_at_ms INTEGER NOT NULL
);
