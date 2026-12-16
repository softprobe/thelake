SELECT spec_id, manifest_json
FROM promotion_specs
WHERE status = 'active'
  AND target_kind = 'business_table'
  AND target_tables = ?1
ORDER BY applied_at_ms DESC
LIMIT 1;
