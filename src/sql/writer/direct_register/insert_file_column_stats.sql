INSERT INTO {{schema}}.ducklake_file_column_stats (
    data_file_id, table_id, column_id, column_size_bytes,
    value_count, null_count, min_value, max_value,
    contains_nan, extra_stats, min_is_exact, max_is_exact
)
SELECT
    u.data_file_id,
    u.table_id,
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
    $1::bigint[],
    $2::bigint[],
    $3::bigint[],
    $4::bigint[],
    $5::bigint[],
    $6::bigint[],
    $7::varchar[],
    $8::varchar[],
    $9::boolean[],
    $10::boolean[],
    $11::boolean[]
) AS u(
    data_file_id,
    table_id,
    column_id,
    column_size_bytes,
    value_count,
    null_count,
    min_value,
    max_value,
    contains_nan,
    min_is_exact,
    max_is_exact
);
