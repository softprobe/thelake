SELECT spec_id, manifest_json
FROM promotion_specs
WHERE status = 'active'
  AND target_kind = ?1;
