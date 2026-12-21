SELECT spec_id, status, COALESCE(target_tables, target_table, ''), manifest_json
FROM promotion_specs
WHERE target_kind = 'telemetry_columns';
