SELECT value::TEXT AS value
FROM postgres_query(
    '{{alias}}',
    'SELECT value::TEXT AS value FROM "{{schema_ident}}".softprobe_catalog_metadata WHERE key = ''{{marker_key}}'' LIMIT 1'
);
