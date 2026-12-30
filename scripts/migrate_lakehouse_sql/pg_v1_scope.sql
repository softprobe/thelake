SELECT physical_scope_id, catalog_alias,
       ducklake_metadata_schema = %s AND rtrim(data_path, '/') = rtrim(%s, '/')
FROM {{schema}}.physical_scope;
