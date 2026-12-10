INSERT INTO {{metadata_schema}}.promotion_specs
  (spec_id, spec_version, target_kind, target_tables, manifest_json, manifest_hash, status)
VALUES ($1, 'softprobe.promotion.v1', $2, $3, $4, $5, 'active')
ON CONFLICT (spec_id) DO UPDATE SET
  target_kind = EXCLUDED.target_kind,
  target_tables = EXCLUDED.target_tables,
  manifest_json = EXCLUDED.manifest_json,
  manifest_hash = EXCLUDED.manifest_hash,
  status = 'active',
  applied_at = NOW();
