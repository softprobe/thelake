SELECT spec_id, manifest_json
FROM {{metadata_schema}}.promotion_specs
WHERE status = 'active' AND target_kind = 'business_table';
