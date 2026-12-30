SELECT target_kind, coalesce(target_tables, target_table, ''), manifest_json
FROM {{schema}}.promotion_specs WHERE status = 'active';
