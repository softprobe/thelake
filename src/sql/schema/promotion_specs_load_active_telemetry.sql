SELECT spec_id, manifest_json
FROM "{{schema}}".promotion_specs
WHERE status = 'active'
  AND target_kind = 'telemetry_columns';
