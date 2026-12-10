INSERT INTO promotion_specs
  (spec_id, spec_version, target_kind, target_tables, manifest_json, manifest_hash, applied_at_ms, status)
VALUES (?1, 'softprobe.promotion.v1', ?2, ?3, ?4, ?5, ?6, 'active')
ON CONFLICT (spec_id) DO UPDATE SET
  target_kind = excluded.target_kind,
  target_tables = excluded.target_tables,
  manifest_json = excluded.manifest_json,
  manifest_hash = excluded.manifest_hash,
  status = 'active',
  applied_at_ms = excluded.applied_at_ms;
