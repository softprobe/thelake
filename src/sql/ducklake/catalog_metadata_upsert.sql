INSERT INTO "{{schema_ident}}".softprobe_catalog_metadata (key, value, updated_at)
VALUES ($1, $2, NOW())
ON CONFLICT (key) DO UPDATE
SET value = EXCLUDED.value,
    updated_at = NOW();
