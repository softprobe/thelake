SELECT snapshot_id, schema_version, next_catalog_id, next_file_id
FROM {{schema}}.ducklake_snapshot
ORDER BY snapshot_id DESC
LIMIT 1;
