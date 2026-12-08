INSERT INTO {{schema}}.ducklake_data_file (
    data_file_id, table_id, begin_snapshot, end_snapshot, file_order,
    path, path_is_relative, file_format, record_count, file_size_bytes,
    footer_size, row_id_start, partition_id, encryption_key, mapping_id,
    partial_max, row_group_count
) VALUES (
    $1, $2, $3, NULL, NULL,
    $4, true, 'parquet', $5, $6,
    $7, $8, $9, NULL, $10,
    NULL, $11
);
