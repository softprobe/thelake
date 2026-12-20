WITH
ins_snapshot AS (
    INSERT INTO {{schema}}.ducklake_snapshot (
        snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id
    ) VALUES ($1, NOW(), $2, $3, $4)
),
ins_changes AS (
    INSERT INTO {{schema}}.ducklake_snapshot_changes (
        snapshot_id, changes_made, author, commit_message, commit_extra_info
    ) VALUES ($1, $5, NULL, NULL, NULL)
),
ins_files AS (
    INSERT INTO {{schema}}.ducklake_data_file (
        data_file_id, table_id, begin_snapshot, end_snapshot, file_order,
        path, path_is_relative, file_format, record_count, file_size_bytes,
        footer_size, row_id_start, partition_id, encryption_key, mapping_id,
        partial_max, row_group_count
    )
    SELECT
        u.data_file_id,
        $6,
        $1,
        NULL::bigint,
        NULL::bigint,
        u.path,
        true,
        'parquet',
        u.record_count,
        u.file_size_bytes,
        u.footer_size,
        u.row_id_start,
        u.partition_id,
        NULL::varchar,
        u.mapping_id,
        NULL::bigint,
        u.row_group_count
    FROM UNNEST(
        $7::bigint[],
        $8::varchar[],
        $9::bigint[],
        $10::bigint[],
        $11::bigint[],
        $12::bigint[],
        $13::bigint[],
        $14::bigint[],
        $15::bigint[]
    ) AS u(
        data_file_id,
        path,
        record_count,
        file_size_bytes,
        footer_size,
        row_id_start,
        partition_id,
        mapping_id,
        row_group_count
    )
),
ins_pv AS (
    INSERT INTO {{schema}}.ducklake_file_partition_value (
        data_file_id, table_id, partition_key_index, partition_value
    )
    SELECT
        u.data_file_id,
        $6,
        u.partition_key_index,
        u.partition_value
    FROM UNNEST(
        $16::bigint[],
        $17::bigint[],
        $18::varchar[]
    ) AS u(data_file_id, partition_key_index, partition_value)
),
ins_fcs AS (
    INSERT INTO {{schema}}.ducklake_file_column_stats (
        data_file_id, table_id, column_id, column_size_bytes,
        value_count, null_count, min_value, max_value,
        contains_nan, extra_stats, min_is_exact, max_is_exact
    )
    SELECT
        u.data_file_id,
        $6,
        u.column_id,
        u.column_size_bytes,
        u.value_count,
        u.null_count,
        u.min_value,
        u.max_value,
        u.contains_nan,
        NULL::varchar,
        u.min_is_exact,
        u.max_is_exact
    FROM UNNEST(
        $19::bigint[],
        $20::bigint[],
        $21::bigint[],
        $22::bigint[],
        $23::bigint[],
        $24::varchar[],
        $25::varchar[],
        $26::boolean[],
        $27::boolean[],
        $28::boolean[]
    ) AS u(
        data_file_id,
        column_id,
        column_size_bytes,
        value_count,
        null_count,
        min_value,
        max_value,
        contains_nan,
        min_is_exact,
        max_is_exact
    )
),
del_ts AS (
    DELETE FROM {{schema}}.ducklake_table_stats
    WHERE table_id = $6
),
ins_ts AS (
    INSERT INTO {{schema}}.ducklake_table_stats (
        table_id, record_count, next_row_id, file_size_bytes
    ) VALUES ($6, $29, $30, $31)
),
del_tcs AS (
    DELETE FROM {{schema}}.ducklake_table_column_stats
    WHERE table_id = $6
),
ins_tcs AS (
    INSERT INTO {{schema}}.ducklake_table_column_stats (
        table_id, column_id, contains_null, contains_nan,
        min_value, max_value, extra_stats, min_is_exact, max_is_exact
    )
    SELECT
        $6,
        u.column_id,
        u.contains_null,
        u.contains_nan,
        u.min_value,
        u.max_value,
        u.extra_stats,
        u.min_is_exact,
        u.max_is_exact
    FROM UNNEST(
        $32::bigint[],
        $33::boolean[],
        $34::boolean[],
        $35::varchar[],
        $36::varchar[],
        $37::varchar[],
        $38::boolean[],
        $39::boolean[]
    ) AS u(
        column_id,
        contains_null,
        contains_nan,
        min_value,
        max_value,
        extra_stats,
        min_is_exact,
        max_is_exact
    )
)
SELECT 1;
