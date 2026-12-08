use super::PhysicalScope;
use crate::config::Config;
use crate::storage::schema::attribute_map::is_variant_column;
use ::arrow::array::{ArrayRef, StringArray, TimestampNanosecondArray};
use ::arrow::compute::{lexsort_to_indices, take, SortColumn, SortOptions};
use ::arrow::datatypes::{DataType, Field, Schema};
use ::arrow::record_batch::RecordBatch;
use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use chrono::{DateTime, Datelike};
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, WriteMultipart};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use parquet_variant_compute::json_to_variant;
use std::sync::Arc;
use uuid::Uuid;

const MULTIPART_THRESHOLD_BYTES: usize = 8 * 1024 * 1024;
const MULTIPART_CHUNK_BYTES: usize = 8 * 1024 * 1024;
const MULTIPART_MAX_CONCURRENCY: usize = 4;
const TARGET_ROW_GROUP_BYTES: usize = 7 * 1024 * 1024;
const ROW_GROUP_SLICE_ROWS: usize = 256;

#[derive(Clone)]
pub(super) struct WarehouseStore {
    pub store: Arc<dyn ObjectStore>,
    pub data_path: String,
    pub key_prefix: String,
    pub is_remote: bool,
}

pub(super) struct EncodedParquet {
    pub bytes: Bytes,
    pub partition: Option<(i32, u32, u32)>,
    pub metadata: ParquetMetaData,
    pub footer_size: i64,
}

pub(super) struct UploadedParquet {
    pub file_uri: String,
    pub table_relative_path: String,
    pub partition: Option<(i32, u32, u32)>,
    pub file_size_bytes: i64,
    pub footer_size: i64,
    pub metadata: ParquetMetaData,
}

pub(super) fn encode_otlp_variant_parquet(
    table_name: &str,
    batch: &RecordBatch,
    zstd_level: i32,
) -> Result<EncodedParquet> {
    if batch.num_rows() == 0 {
        return Err(anyhow!("cannot encode empty RecordBatch"));
    }

    let partition = extract_partition_date(batch);
    let sorted = sort_batch_for_otlp_layout(batch)?;
    let converted = convert_variant_columns(table_name, &sorted)?;

    let schema = converted.schema();
    let mut buffer = Vec::new();
    let level = ZstdLevel::try_new(zstd_level)
        .map_err(|e| anyhow!("invalid Parquet zstd compression level {zstd_level}: {e}"))?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(level))
        .build();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, Some(props))?;
    let total_rows = converted.num_rows();
    let mut offset = 0;
    let mut group_uncompressed_bytes = 0usize;
    while offset < total_rows {
        let len = (total_rows - offset).min(ROW_GROUP_SLICE_ROWS);
        let slice = converted.slice(offset, len);
        group_uncompressed_bytes += slice.get_array_memory_size();
        writer.write(&slice)?;
        offset += len;
        if offset < total_rows && group_uncompressed_bytes >= TARGET_ROW_GROUP_BYTES {
            writer.flush()?;
            group_uncompressed_bytes = 0;
        }
    }
    let metadata = writer.close()?;
    if buffer.len() < 8 {
        return Err(anyhow!("encoded Parquet buffer shorter than 8-byte footer"));
    }
    let footer_len = u32::from_le_bytes(
        buffer[buffer.len() - 8..buffer.len() - 4]
            .try_into()
            .map_err(|_| anyhow!("failed to read Parquet footer length"))?,
    );

    Ok(EncodedParquet {
        bytes: Bytes::from(buffer),
        partition,
        metadata,
        footer_size: i64::from(footer_len),
    })
}

fn sort_batch_for_otlp_layout(batch: &RecordBatch) -> Result<RecordBatch> {
    if batch.num_rows() <= 1 {
        return Ok(batch.clone());
    }
    let schema = batch.schema();
    let sort_columns: Vec<SortColumn> = ["session_id", "timestamp", "trace_id"]
        .into_iter()
        .filter_map(|name| schema.index_of(name).ok())
        .map(|idx| SortColumn {
            values: batch.column(idx).clone(),
            options: Some(SortOptions {
                descending: false,
                nulls_first: false,
            }),
        })
        .collect();
    if sort_columns.is_empty() {
        return Ok(batch.clone());
    }
    let indices = lexsort_to_indices(&sort_columns, None)?;
    let sorted_columns = batch
        .columns()
        .iter()
        .map(|col| take(col.as_ref(), &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    RecordBatch::try_new(schema, sorted_columns).map_err(Into::into)
}

fn convert_variant_columns(table_name: &str, batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let has_variant = schema.fields().iter().any(|field| {
        is_variant_column(table_name, field.name()) && *field.data_type() == DataType::Utf8
    });
    if !has_variant {
        return Ok(batch.clone());
    }

    let mut fields: Vec<Field> = Vec::with_capacity(schema.fields().len());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (idx, field) in schema.fields().iter().enumerate() {
        let col = batch.column(idx);
        if is_variant_column(table_name, field.name()) && *field.data_type() == DataType::Utf8 {
            let string_col = col
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| anyhow!("column {} expected Utf8 StringArray", field.name()))?;
            let input: ArrayRef = Arc::new(string_col.clone());
            let variant_arr = json_to_variant(&input)
                .with_context(|| format!("failed to encode VARIANT column {}", field.name()))?;
            fields.push(variant_arr.field(field.name()));
            columns.push(Arc::new(variant_arr.into_inner()));
        } else {
            fields.push(field.as_ref().clone());
            columns.push(col.clone());
        }
    }

    let next_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new(next_schema, columns).map_err(Into::into)
}

fn extract_partition_date(batch: &RecordBatch) -> Option<(i32, u32, u32)> {
    let idx = batch.schema().index_of("timestamp").ok()?;
    let ts_col = batch
        .column(idx)
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()?;
    if ts_col.is_empty() {
        return None;
    }
    let dt = DateTime::from_timestamp_nanos(ts_col.value(0));
    Some((dt.year(), dt.month(), dt.day()))
}

pub(super) async fn upload_parquet_to_warehouse(
    warehouse: &WarehouseStore,
    scope: &PhysicalScope,
    table_name: &str,
    encoded: EncodedParquet,
) -> Result<UploadedParquet> {
    let file_name = format!("thelake-{}.parquet", Uuid::new_v4());
    let table_relative_path = match encoded.partition {
        Some((year, month, day)) => format!("year={year:04}/month={month}/day={day}/{file_name}"),
        None => file_name,
    };
    let rel_path = format!(
        "{}/{table_name}/{table_relative_path}",
        scope.pg_namespace()
    );

    let file_size_bytes = encoded.bytes.len() as i64;
    let full_key = if warehouse.key_prefix.is_empty() {
        rel_path.clone()
    } else {
        format!("{}/{rel_path}", warehouse.key_prefix)
    };
    let object_path = ObjectPath::from(full_key.as_str());

    if warehouse.is_remote && encoded.bytes.len() > MULTIPART_THRESHOLD_BYTES {
        let upload = warehouse.store.put_multipart(&object_path).await?;
        let mut writer = WriteMultipart::new_with_chunk_size(upload, MULTIPART_CHUNK_BYTES);
        for chunk in encoded.bytes.chunks(MULTIPART_CHUNK_BYTES) {
            writer.wait_for_capacity(MULTIPART_MAX_CONCURRENCY).await?;
            writer.write(chunk);
        }
        writer.finish().await?;
    } else {
        warehouse
            .store
            .put(&object_path, PutPayload::from(encoded.bytes))
            .await?;
    }

    Ok(UploadedParquet {
        file_uri: format!("{}/{rel_path}", warehouse.data_path),
        table_relative_path,
        partition: encoded.partition,
        file_size_bytes,
        footer_size: encoded.footer_size,
        metadata: encoded.metadata,
    })
}

pub(super) fn build_warehouse_store(config: &Config, data_path: &str) -> Result<WarehouseStore> {
    let data_path = data_path.trim_end_matches('/');
    if let Some(rest) = data_path.strip_prefix("gs://") {
        let (bucket, prefix) = split_bucket_prefix(rest)?;
        let creds = config.resolve_object_store_credentials(data_path);
        let (Some(key_id), Some(secret)) = (creds.access_key_id, creds.secret_access_key) else {
            return Err(anyhow!(
                "GCS_HMAC_ACCESS_KEY_ID and GCS_HMAC_SECRET are required for direct gs:// upload to {data_path}"
            ));
        };
        let store = AmazonS3Builder::new()
            .with_endpoint("https://storage.googleapis.com")
            .with_bucket_name(bucket)
            .with_access_key_id(key_id)
            .with_secret_access_key(secret)
            .with_region("auto")
            .with_virtual_hosted_style_request(false)
            .build()?;
        return Ok(WarehouseStore {
            store: Arc::new(store),
            data_path: data_path.to_string(),
            key_prefix: prefix.to_string(),
            is_remote: true,
        });
    }

    if let Some(rest) = data_path.strip_prefix("s3://") {
        let (bucket, prefix) = split_bucket_prefix(rest)?;
        let creds = config.resolve_object_store_credentials(data_path);
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(bucket)
            .with_region(&config.object_store.region)
            .with_virtual_hosted_style_request(false);
        if let Some(endpoint) = config.object_store.endpoint.as_ref() {
            builder = builder.with_endpoint(endpoint);
            if endpoint.starts_with("http://") {
                builder = builder.with_allow_http(true);
            }
        }
        if let Some(key_id) = creds.access_key_id {
            builder = builder.with_access_key_id(key_id);
        }
        if let Some(secret) = creds.secret_access_key {
            builder = builder.with_secret_access_key(secret);
        }
        if let Some(token) = creds.session_token {
            builder = builder.with_token(token);
        }
        let store = builder.build()?;
        return Ok(WarehouseStore {
            store: Arc::new(store),
            data_path: data_path.to_string(),
            key_prefix: prefix.to_string(),
            is_remote: true,
        });
    }

    std::fs::create_dir_all(data_path)?;
    let store = LocalFileSystem::new_with_prefix(data_path)?;
    Ok(WarehouseStore {
        store: Arc::new(store),
        data_path: data_path.to_string(),
        key_prefix: String::new(),
        is_remote: false,
    })
}

fn split_bucket_prefix(rest: &str) -> Result<(&str, &str)> {
    let trimmed = rest.trim_matches('/');
    if trimmed.is_empty() {
        return Err(anyhow!("object store URI is missing bucket name"));
    }
    match trimmed.split_once('/') {
        Some((bucket, prefix)) => Ok((bucket, prefix.trim_matches('/'))),
        None => Ok((trimmed, "")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::Span;
    use crate::session_summary::test_span::span_at;
    use crate::storage::schema::tables::TraceTable;
    use duckdb::Connection;

    #[test]
    fn direct_variant_parquet_registers_via_ducklake_add_data_files() {
        let dir = tempfile::tempdir().unwrap();
        let cat_path = dir.path().join("cat.ducklake");
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();

        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("INSTALL ducklake; LOAD ducklake;")
            .unwrap();
        conn.execute_batch(&format!(
            "ATTACH 'ducklake:{}' AS dl (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0);",
            cat_path.display(),
            data_dir.display()
        ))
        .unwrap();
        let base_ddl = crate::sql::schema::base_table_ddl("traces").unwrap();
        let ddl =
            crate::storage::ducklake::layout::otlp_create_table_ddl(&conn, base_ddl, "traces")
                .unwrap();
        conn.execute_batch(&format!("USE dl; {ddl}")).unwrap();

        let mut span = span_at("sess-direct", 1_764_790_000);
        span.attributes
            .insert("http.method".to_string(), "POST".to_string());
        let schema = TraceTable::schema_with_promoted_columns(&[]);
        let batches = Span::to_record_batches_by_date(vec![span], &schema).unwrap();
        let encoded = encode_otlp_variant_parquet("traces", &batches[0], 1).unwrap();

        let out_file = data_dir.join("main/traces/year=2025/month=12/day=03/test.parquet");
        std::fs::create_dir_all(out_file.parent().unwrap()).unwrap();
        std::fs::write(&out_file, &encoded.bytes).unwrap();

        let sql = crate::sql::writer::add_data_files_sql(
            "dl",
            "main",
            "traces",
            out_file.to_string_lossy().as_ref(),
        );
        conn.execute_batch(&sql).unwrap();

        let method: String = conn
            .query_row(
                "SELECT CAST(attributes['http.method'] AS VARCHAR) FROM dl.main.traces LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(method.trim_matches('"'), "POST");
    }

    #[test]
    fn direct_variant_parquet_sorts_by_session_id_and_timestamp() {
        let mut s_b2 = span_at("sess-b", 1_764_790_020);
        s_b2.span_id = "sp-b2".into();
        let mut s_a1 = span_at("sess-a", 1_764_790_005);
        s_a1.span_id = "sp-a1".into();
        let mut s_b1 = span_at("sess-b", 1_764_790_010);
        s_b1.span_id = "sp-b1".into();
        let mut s_a2 = span_at("sess-a", 1_764_790_015);
        s_a2.span_id = "sp-a2".into();

        let schema = TraceTable::schema_with_promoted_columns(&[]);
        let batches =
            Span::to_record_batches_by_date(vec![s_b2, s_a1, s_b1, s_a2], &schema).unwrap();
        let sorted = sort_batch_for_otlp_layout(&batches[0]).unwrap();
        let sid_col = sorted
            .column(sorted.schema().index_of("session_id").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let span_col = sorted
            .column(sorted.schema().index_of("span_id").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let got: Vec<(&str, &str)> = (0..sorted.num_rows())
            .map(|i| (sid_col.value(i), span_col.value(i)))
            .collect();
        assert_eq!(
            got,
            vec![
                ("sess-a", "sp-a1"),
                ("sess-a", "sp-a2"),
                ("sess-b", "sp-b1"),
                ("sess-b", "sp-b2"),
            ]
        );
    }
}
