INSERT INTO {{schema}}.ducklake_file_partition_value (
    data_file_id, table_id, partition_key_index, partition_value
)
SELECT * FROM UNNEST(
    $1::bigint[],
    $2::bigint[],
    $3::bigint[],
    $4::varchar[]
);
