SELECT jsonb_build_object(
    'file_count', (SELECT COUNT(*) FROM {{schema}}.ducklake_data_file WHERE table_id = $1 AND end_snapshot IS NULL),
    'sum_records', (SELECT COALESCE(SUM(record_count), 0)::bigint FROM {{schema}}.ducklake_data_file WHERE table_id = $1 AND end_snapshot IS NULL),
    'sum_bytes', (SELECT COALESCE(SUM(file_size_bytes), 0)::bigint FROM {{schema}}.ducklake_data_file WHERE table_id = $1 AND end_snapshot IS NULL),
    'table_stats_records', (SELECT record_count FROM {{schema}}.ducklake_table_stats WHERE table_id = $1),
    'table_stats_next_row_id', (SELECT next_row_id FROM {{schema}}.ducklake_table_stats WHERE table_id = $1),
    'table_stats_bytes', (SELECT file_size_bytes FROM {{schema}}.ducklake_table_stats WHERE table_id = $1),
    'table_stats_row_count', (SELECT COUNT(*) FROM {{schema}}.ducklake_table_stats WHERE table_id = $1),
    'row_id_ranges', COALESCE((
        SELECT jsonb_agg(jsonb_build_object(
            'data_file_id', data_file_id,
            'row_id_start', row_id_start,
            'record_count', record_count,
            'mapping_id', mapping_id
        ) ORDER BY row_id_start, data_file_id)
        FROM {{schema}}.ducklake_data_file
        WHERE table_id = $1 AND end_snapshot IS NULL
    ), '[]'::jsonb),
    'distinct_mappings', (SELECT COUNT(DISTINCT mapping_id) FROM {{schema}}.ducklake_column_mapping WHERE table_id = $1),
    'session_id_stats', (
        SELECT jsonb_build_object('min', min_value, 'max', max_value, 'contains_null', contains_null)
        FROM {{schema}}.ducklake_table_column_stats
        WHERE table_id = $1 AND column_id = (
            SELECT column_id FROM {{schema}}.ducklake_column
            WHERE table_id = $1 AND column_name = 'session_id' AND end_snapshot IS NULL
        )
    )
)::text;
