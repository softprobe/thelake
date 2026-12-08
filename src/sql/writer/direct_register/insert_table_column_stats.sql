INSERT INTO {{schema}}.ducklake_table_column_stats (
    table_id, column_id, contains_null, contains_nan,
    min_value, max_value, extra_stats, min_is_exact, max_is_exact
)
SELECT * FROM UNNEST(
    $1::bigint[],
    $2::bigint[],
    $3::boolean[],
    $4::boolean[],
    $5::varchar[],
    $6::varchar[],
    $7::varchar[],
    $8::boolean[],
    $9::boolean[]
);
