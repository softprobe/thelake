INSERT INTO softprobe_catalog_metadata (key, value, updated_at_ms)
VALUES (?1, ?2, ?3)
ON CONFLICT (key) DO UPDATE SET
  value = excluded.value,
  updated_at_ms = excluded.updated_at_ms;
