{{otlp_layout_sql}}
SET preserve_insertion_order = getvariable('thelake_otlp_preserve_insertion_order');
SET VARIABLE thelake_catalog_alias = '{{catalog_alias}}';
SET VARIABLE thelake_metadata_schema = '{{metadata_schema}}';
SET VARIABLE thelake_compaction_enabled = {{compaction_enabled}};
SET VARIABLE thelake_reader_safety_grace_seconds = {{reader_safety_grace_seconds}};

CREATE OR REPLACE TEMP TABLE thelake_maintenance_result (
  table_name VARCHAR,
  action VARCHAR,
  status VARCHAR,
  files_processed BIGINT,
  files_created BIGINT
);

CREATE OR REPLACE TEMP TABLE thelake_maintenance_tables AS
SELECT requested.table_name, lake.table_name IS NOT NULL AS table_exists
FROM (VALUES ('traces'), ('logs'), ('scores')) AS requested(table_name)
LEFT JOIN duckdb_tables() AS lake
  ON lake.database_name = getvariable('thelake_catalog_alias')
 AND lake.schema_name = getvariable('thelake_metadata_schema')
 AND lake.table_name = requested.table_name;

CREATE OR REPLACE TEMP TABLE thelake_flushed_inlined_data AS
SELECT schema_name, table_name, sum(rows_flushed)::BIGINT AS rows_flushed
FROM ducklake_flush_inlined_data(
  getvariable('thelake_catalog_alias'),
  schema_name => getvariable('thelake_metadata_schema'))
GROUP BY schema_name, table_name;

INSERT INTO thelake_maintenance_result
SELECT table_name, 'flush_inlined_data', 'completed', rows_flushed, 0
FROM thelake_flushed_inlined_data;

SET VARIABLE thelake_merge_sql = (
  SELECT coalesce(string_agg(
    format(
      'SELECT ''{}''::VARCHAR AS table_name, coalesce(sum(files_processed), 0)::BIGINT AS files_processed, coalesce(sum(files_created), 0)::BIGINT AS files_created FROM ducklake_merge_adjacent_files(getvariable(''thelake_catalog_alias''), ''{}'', schema => getvariable(''thelake_metadata_schema''))',
      tables.table_name, tables.table_name
    ),
    ' UNION ALL '
  ), 'SELECT NULL::VARCHAR AS table_name, 0::BIGINT AS files_processed, 0::BIGINT AS files_created WHERE FALSE')
  FROM thelake_maintenance_tables AS tables
  WHERE getvariable('thelake_compaction_enabled')
    AND tables.table_exists
);

CREATE OR REPLACE TEMP TABLE thelake_merge_results AS
SELECT * FROM query(getvariable('thelake_merge_sql'));

INSERT INTO thelake_maintenance_result
SELECT tables.table_name, 'merge',
       CASE WHEN getvariable('thelake_compaction_enabled') AND tables.table_exists
         THEN 'completed' ELSE 'skipped' END,
       coalesce(merge.files_processed, 0), coalesce(merge.files_created, 0)
FROM thelake_maintenance_tables AS tables
LEFT JOIN thelake_merge_results AS merge USING (table_name);

{{metadata_cleanup_sql}}

SELECT * FROM thelake_maintenance_result ORDER BY table_name, action;
