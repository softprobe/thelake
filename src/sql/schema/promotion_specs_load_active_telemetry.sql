SELECT spec_id, manifest_json
FROM "{{schema}}".promotion_specs
WHERE status = 'active'
  AND target_kind = 'telemetry_columns'
ORDER BY applied_at DESC, spec_id ASC;
