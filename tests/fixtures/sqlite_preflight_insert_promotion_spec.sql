INSERT INTO promotion_specs (
  spec_id, spec_version, target_kind, target_tables,
  manifest_json, manifest_hash, applied_at_ms, status
) VALUES (?1, 'softprobe.promotion.v1', 'telemetry_columns', ?4, ?2, 'h1', 0, ?3);
