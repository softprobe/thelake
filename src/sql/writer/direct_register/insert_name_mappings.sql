INSERT INTO {{schema}}.ducklake_name_mapping (
    mapping_id, column_id, source_name, target_field_id, parent_column, is_partition
)
SELECT * FROM UNNEST(
    $1::bigint[],
    $2::bigint[],
    $3::varchar[],
    $4::bigint[],
    $5::bigint[],
    $6::boolean[]
);
