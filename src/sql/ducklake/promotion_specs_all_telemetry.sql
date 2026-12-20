SELECT
    spec_id::TEXT AS spec_id,
    status::TEXT AS status,
    COALESCE(target_tables, target_table, '')::TEXT AS target_tables,
    manifest_json::TEXT AS manifest_json
FROM "{{schema_ident}}".promotion_specs
WHERE target_kind = 'telemetry_columns';
