SELECT value
FROM "{{schema_ident}}".softprobe_catalog_metadata
WHERE key = $1;
