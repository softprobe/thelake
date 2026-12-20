SELECT * FROM postgres_execute(
    '{{alias}}',
    'DELETE FROM "{{schema_ident}}".softprobe_catalog_metadata WHERE key = ''{{marker_key}}'';'
);
