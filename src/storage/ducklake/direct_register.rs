//! Direct PostgreSQL catalog registration for DuckLake `1.1` Parquet files.
//!
//! Writes the exact 8 DuckLake metadata tables in a single PostgreSQL
//! transaction serialized with `pg_advisory_xact_lock`, avoiding per-flush
//! DuckDB `CALL ducklake_add_data_files(...)` GCS footer re-reads and
//! optimistic snapshot retry storms. Any unrecognized catalog version,
//! encryption flag, or schema layout returns [`DirectRegisterOutcome::Fallback`]
//! without mutating catalog state so the caller falls back to DuckDB.

use super::direct_parquet::UploadedParquet;
use super::util::{parse_postgres_kv_config, quote_pg_ident};
use super::PhysicalScope;
use crate::sql::writer::direct_register as sql;
use anyhow::{Context, Result};
use chrono::{DateTime, NaiveDate, Timelike};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;
use tokio_postgres::error::SqlState;
use tokio_postgres::NoTls;

const SUPPORTED_DUCKLAKE_VERSION: &str = "1.1";
const SNAPSHOT_LOCK_DOMAIN: &str = "ducklake_snapshot";
const MAX_SNAPSHOT_RETRIES: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum DirectRegisterOutcome {
    Committed {
        snapshot_id: i64,
        files_registered: usize,
    },
    Fallback(&'static str),
}

#[derive(Clone)]
pub(super) struct DirectCatalogRegistrar {
    pool: Pool,
}

#[derive(Debug, Clone)]
struct ActiveColumn {
    column_id: i64,
    column_name: String,
    column_type: String,
}

#[derive(Debug, Clone)]
struct PartitionSpec {
    partition_id: i64,
    keys: Vec<(i64, i64, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NameMappingEntry {
    column_id: i64,
    source_name: String,
    target_field_id: i64,
    parent_column: Option<i64>,
    is_partition: bool,
}

#[derive(Debug, Clone, PartialEq)]
struct FileColumnStatsRow {
    column_id: i64,
    column_size_bytes: i64,
    value_count: Option<i64>,
    null_count: Option<i64>,
    min_value: Option<String>,
    max_value: Option<String>,
    contains_nan: Option<bool>,
    min_is_exact: Option<bool>,
    max_is_exact: Option<bool>,
}

#[derive(Debug, Clone, PartialEq)]
struct TableColumnStatsRow {
    column_id: i64,
    contains_null: Option<bool>,
    contains_nan: Option<bool>,
    min_value: Option<String>,
    max_value: Option<String>,
    extra_stats: Option<String>,
    min_is_exact: Option<bool>,
    max_is_exact: Option<bool>,
}

impl DirectCatalogRegistrar {
    pub(super) fn from_metadata_path(metadata_path: &str, max_pool_size: usize) -> Result<Self> {
        let mut pg = tokio_postgres::Config::new();
        parse_postgres_kv_config(&mut pg, metadata_path)?;
        let mgr = Manager::from_config(
            pg,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        let pool = Pool::builder(mgr)
            .max_size(max_pool_size.max(2))
            .build()
            .context("failed to build direct catalog Postgres pool")?;
        Ok(Self { pool })
    }

    pub(super) async fn register_files(
        &self,
        scope: &PhysicalScope,
        table_name: &str,
        files: &[UploadedParquet],
    ) -> Result<DirectRegisterOutcome> {
        if files.is_empty() {
            return Ok(DirectRegisterOutcome::Committed {
                snapshot_id: 0,
                files_registered: 0,
            });
        }

        for attempt in 0..MAX_SNAPSHOT_RETRIES {
            match self.register_files_once(scope, table_name, files).await {
                Ok(outcome) => return Ok(outcome),
                Err(err)
                    if is_retryable_catalog_conflict(&err)
                        && attempt + 1 < MAX_SNAPSHOT_RETRIES =>
                {
                    tokio::time::sleep(Duration::from_millis(5 * (attempt as u64 + 1))).await;
                }
                Err(err) if is_retryable_catalog_conflict(&err) => {
                    return Ok(DirectRegisterOutcome::Fallback("snapshot_conflict"));
                }
                Err(err) => return Err(err),
            }
        }

        Ok(DirectRegisterOutcome::Fallback(
            "snapshot_retries_exhausted",
        ))
    }

    async fn register_files_once(
        &self,
        scope: &PhysicalScope,
        table_name: &str,
        files: &[UploadedParquet],
    ) -> Result<DirectRegisterOutcome> {
        let schema_name = scope.pg_namespace();
        let quoted_schema = quote_pg_ident(schema_name);

        let mut client = self
            .pool
            .get()
            .await
            .context("direct catalog Postgres checkout failed")?;
        let tx = client
            .transaction()
            .await
            .context("direct catalog BEGIN failed")?;

        tx.execute(
            sql::acquire_snapshot_lock_sql(),
            &[&schema_name, &SNAPSHOT_LOCK_DOMAIN],
        )
        .await
        .context("direct catalog advisory lock failed")?;

        // Read the latest snapshot first so any concurrent DuckDB DDL or
        // maintenance commit that does not acquire our advisory lock is
        // guaranteed to collide on ducklake_snapshot_pkey and roll back.
        let Some(snap_row) = tx
            .query_opt(&sql::load_latest_snapshot_sql(&quoted_schema), &[])
            .await
            .context("direct catalog latest snapshot query failed")?
        else {
            return Ok(DirectRegisterOutcome::Fallback("missing_snapshot"));
        };
        let prev_snapshot_id: i64 = snap_row.get(0);
        let schema_version: i64 = snap_row.get(1);
        let next_catalog_id: i64 = snap_row.get(2);
        let prev_next_file_id: i64 = snap_row.get(3);

        // 1. Validate catalog version and encryption flag at boundary.
        let meta_rows = tx
            .query(&sql::load_metadata_sql(&quoted_schema), &[])
            .await
            .context("direct catalog metadata query failed")?;
        let mut version: Option<String> = None;
        let mut encrypted: Option<String> = None;
        for row in meta_rows {
            let k: String = row.get(0);
            let v: String = row.get(1);
            match k.as_str() {
                "version" => version = Some(v),
                "encrypted" => encrypted = Some(v),
                _ => {}
            }
        }
        if version.as_deref() != Some(SUPPORTED_DUCKLAKE_VERSION) {
            return Ok(DirectRegisterOutcome::Fallback(
                "unsupported_ducklake_version",
            ));
        }
        if encrypted.as_deref() != Some("false") {
            return Ok(DirectRegisterOutcome::Fallback(
                "encrypted_catalog_unsupported",
            ));
        }

        // 2. Resolve active schema & table identity and verify relative layout.
        let Some(identity_row) = tx
            .query_opt(
                &sql::load_table_identity_sql(&quoted_schema),
                &[&schema_name, &table_name],
            )
            .await
            .context("direct catalog table identity query failed")?
        else {
            return Ok(DirectRegisterOutcome::Fallback("table_not_found"));
        };
        let schema_path: String = identity_row.get(1);
        let schema_rel: bool = identity_row.get(2);
        let table_id: i64 = identity_row.get(3);
        let table_path: String = identity_row.get(4);
        let table_rel: bool = identity_row.get(5);
        if !schema_rel
            || !table_rel
            || schema_path != format!("{schema_name}/")
            || table_path != format!("{table_name}/")
        {
            return Ok(DirectRegisterOutcome::Fallback("non_standard_table_path"));
        }

        // 3. Load active top-level columns.
        let col_rows = tx
            .query(&sql::load_active_columns_sql(&quoted_schema), &[&table_id])
            .await
            .context("direct catalog active columns query failed")?;
        let mut active_columns = Vec::with_capacity(col_rows.len());
        for row in col_rows {
            let parent_column: Option<i64> = row.get(4);
            if parent_column.is_some() {
                return Ok(DirectRegisterOutcome::Fallback("nested_column_unsupported"));
            }
            active_columns.push(ActiveColumn {
                column_id: row.get(0),
                column_name: row.get(2),
                column_type: row.get(3),
            });
        }
        if active_columns.is_empty() {
            return Ok(DirectRegisterOutcome::Fallback("empty_table_columns"));
        }

        // 4. Load active partition spec.
        let part_rows = tx
            .query(
                &sql::load_active_partition_sql(&quoted_schema),
                &[&table_id],
            )
            .await
            .context("direct catalog partition query failed")?;
        let partition_spec = if part_rows.is_empty() {
            None
        } else {
            let partition_id: i64 = part_rows[0].get(0);
            let mut keys = Vec::new();
            for row in part_rows {
                let key_idx: Option<i64> = row.get(1);
                let col_id: Option<i64> = row.get(2);
                let transform: Option<String> = row.get(3);
                if let (Some(idx), Some(cid), Some(tf)) = (key_idx, col_id, transform) {
                    keys.push((idx, cid, tf));
                }
            }
            Some(PartitionSpec { partition_id, keys })
        };

        let timestamp_col_id = active_columns
            .iter()
            .find(|c| c.column_name == "timestamp")
            .map(|c| c.column_id);

        // Validate every file's partition values and stats before writing anything.
        let mut per_file_partitions: Vec<Vec<(i64, String)>> = Vec::with_capacity(files.len());
        let mut per_file_stats: Vec<Vec<FileColumnStatsRow>> = Vec::with_capacity(files.len());
        let mut per_file_mappings: Vec<Vec<NameMappingEntry>> = Vec::with_capacity(files.len());

        for file in files {
            let Some(mapping) = build_name_mapping_entries(&file.metadata, &active_columns) else {
                return Ok(DirectRegisterOutcome::Fallback(
                    "parquet_column_mapping_mismatch",
                ));
            };
            per_file_mappings.push(mapping);

            let Some(stats) = extract_file_column_stats(&file.metadata, &active_columns) else {
                return Ok(DirectRegisterOutcome::Fallback(
                    "unsupported_column_stats_type",
                ));
            };

            let Some(pvals) = resolve_partition_values(
                partition_spec.as_ref(),
                file.partition,
                timestamp_col_id,
                &stats,
            ) else {
                return Ok(DirectRegisterOutcome::Fallback(
                    "unsupported_partition_transform",
                ));
            };
            per_file_partitions.push(pvals);
            per_file_stats.push(stats);
        }

        // 6. Resolve or create mapping_id for each file's column set.
        // DuckLake allocates both mapping_id and data_file_id from ducklake_snapshot.next_file_id.
        let existing_mapping_rows = tx
            .query(&sql::load_column_mappings_sql(&quoted_schema), &[&table_id])
            .await
            .context("direct catalog column mappings query failed")?;
        let mut existing_mappings: BTreeMap<i64, Vec<NameMappingEntry>> = BTreeMap::new();
        for row in existing_mapping_rows {
            let mapping_id: i64 = row.get(0);
            existing_mappings
                .entry(mapping_id)
                .or_default()
                .push(NameMappingEntry {
                    column_id: row.get(1),
                    source_name: row.get(2),
                    target_field_id: row.get(3),
                    parent_column: row.get(4),
                    is_partition: row.get(5),
                });
        }

        let mut next_file_id = prev_next_file_id;
        let mut file_mapping_ids: Vec<i64> = Vec::with_capacity(files.len());
        for entries in &per_file_mappings {
            if let Some((&found_id, _)) = existing_mappings
                .iter()
                .find(|(_, existing)| existing.as_slice() == entries.as_slice())
            {
                file_mapping_ids.push(found_id);
                continue;
            }
            let mapping_id = next_file_id;
            next_file_id += 1;
            tx.execute(
                &sql::insert_column_mapping_sql(&quoted_schema),
                &[&mapping_id, &table_id],
            )
            .await
            .context("direct catalog insert_column_mapping failed")?;
            let m_ids: Vec<i64> = vec![mapping_id; entries.len()];
            let c_ids: Vec<i64> = entries.iter().map(|e| e.column_id).collect();
            let s_names: Vec<&str> = entries.iter().map(|e| e.source_name.as_str()).collect();
            let t_ids: Vec<i64> = entries.iter().map(|e| e.target_field_id).collect();
            let p_cols: Vec<Option<i64>> = entries.iter().map(|e| e.parent_column).collect();
            let is_parts: Vec<bool> = entries.iter().map(|e| e.is_partition).collect();
            tx.execute(
                &sql::insert_name_mappings_sql(&quoted_schema),
                &[&m_ids, &c_ids, &s_names, &t_ids, &p_cols, &is_parts],
            )
            .await
            .context("direct catalog insert_name_mappings failed")?;
            existing_mappings.insert(mapping_id, entries.clone());
            file_mapping_ids.push(mapping_id);
        }

        // 7. Load existing table_stats & table_column_stats.
        let existing_table_stats = tx
            .query_opt(&sql::load_table_stats_sql(&quoted_schema), &[&table_id])
            .await
            .context("direct catalog load_table_stats failed")?;
        let (has_table_stats, mut total_records, mut next_row_id, mut total_bytes) =
            match existing_table_stats {
                Some(row) => (
                    true,
                    row.get::<_, i64>(0),
                    row.get::<_, i64>(1),
                    row.get::<_, i64>(2),
                ),
                None => (false, 0i64, 0i64, 0i64),
            };

        let existing_tcs_rows = tx
            .query(
                &sql::load_table_column_stats_sql(&quoted_schema),
                &[&table_id],
            )
            .await
            .context("direct catalog load_table_column_stats failed")?;
        let mut table_col_stats: BTreeMap<i64, TableColumnStatsRow> = BTreeMap::new();
        for row in existing_tcs_rows {
            let cid: i64 = row.get(0);
            table_col_stats.insert(
                cid,
                TableColumnStatsRow {
                    column_id: cid,
                    contains_null: row.get(1),
                    contains_nan: row.get(2),
                    min_value: row.get(3),
                    max_value: row.get(4),
                    extra_stats: row.get(5),
                    min_is_exact: row.get(6),
                    max_is_exact: row.get(7),
                },
            );
        }

        // 8. Allocate snapshot + file IDs and insert snapshot & snapshot_changes.
        let new_snapshot_id = prev_snapshot_id + 1;
        let first_data_file_id = next_file_id;
        let new_next_file_id = first_data_file_id + files.len() as i64;
        tx.execute(
            &sql::insert_snapshot_sql(&quoted_schema),
            &[
                &new_snapshot_id,
                &schema_version,
                &next_catalog_id,
                &new_next_file_id,
            ],
        )
        .await
        .context("direct catalog insert_snapshot failed")?;

        let changes_made = format!("inserted_into_table:{table_id}");
        tx.execute(
            &sql::insert_snapshot_changes_sql(&quoted_schema),
            &[&new_snapshot_id, &changes_made],
        )
        .await
        .context("direct catalog insert_snapshot_changes failed")?;

        // 9. Insert data_file, file_partition_value, and file_column_stats.
        let mut all_pv_file_ids = Vec::new();
        let mut all_pv_table_ids = Vec::new();
        let mut all_pv_key_indices = Vec::new();
        let mut all_pv_values = Vec::new();

        let mut all_fcs_file_ids = Vec::new();
        let mut all_fcs_table_ids = Vec::new();
        let mut all_fcs_col_ids = Vec::new();
        let mut all_fcs_sizes = Vec::new();
        let mut all_fcs_val_counts = Vec::new();
        let mut all_fcs_null_counts = Vec::new();
        let mut all_fcs_mins = Vec::new();
        let mut all_fcs_maxs = Vec::new();
        let mut all_fcs_nans = Vec::new();
        let mut all_fcs_min_exact = Vec::new();
        let mut all_fcs_max_exact = Vec::new();

        let col_types: HashMap<i64, &str> = active_columns
            .iter()
            .map(|c| (c.column_id, c.column_type.as_str()))
            .collect();

        for (idx, file) in files.iter().enumerate() {
            let data_file_id = first_data_file_id + idx as i64;
            let record_count = file.metadata.file_metadata().num_rows();
            let row_group_count = file.metadata.num_row_groups() as i64;
            let row_id_start = next_row_id;
            let partition_id = partition_spec.as_ref().map(|p| p.partition_id);
            let mapping_id = file_mapping_ids[idx];

            tx.execute(
                &sql::insert_data_file_sql(&quoted_schema),
                &[
                    &data_file_id,
                    &table_id,
                    &new_snapshot_id,
                    &file.table_relative_path,
                    &record_count,
                    &file.file_size_bytes,
                    &file.footer_size,
                    &row_id_start,
                    &partition_id,
                    &mapping_id,
                    &row_group_count,
                ],
            )
            .await
            .map_err(|err| {
                let detail = err
                    .as_db_error()
                    .map(|db| format!("{}: {}", db.code().code(), db.message()))
                    .unwrap_or_else(|| err.to_string());
                anyhow::Error::new(err)
                    .context(format!("direct catalog insert_data_file failed: {detail}"))
            })?;

            total_records += record_count;
            next_row_id += record_count;
            total_bytes += file.file_size_bytes;

            for (key_idx, val) in &per_file_partitions[idx] {
                all_pv_file_ids.push(data_file_id);
                all_pv_table_ids.push(table_id);
                all_pv_key_indices.push(*key_idx);
                all_pv_values.push(val.as_str());
            }

            for fcs in &per_file_stats[idx] {
                all_fcs_file_ids.push(data_file_id);
                all_fcs_table_ids.push(table_id);
                all_fcs_col_ids.push(fcs.column_id);
                all_fcs_sizes.push(fcs.column_size_bytes);
                all_fcs_val_counts.push(fcs.value_count);
                all_fcs_null_counts.push(fcs.null_count);
                all_fcs_mins.push(fcs.min_value.as_deref());
                all_fcs_maxs.push(fcs.max_value.as_deref());
                all_fcs_nans.push(fcs.contains_nan);
                all_fcs_min_exact.push(fcs.min_is_exact);
                all_fcs_max_exact.push(fcs.max_is_exact);

                let col_type = col_types.get(&fcs.column_id).copied().unwrap_or("");
                let merged = match table_col_stats.get(&fcs.column_id) {
                    Some(existing) => merge_table_column_stats(existing, fcs, col_type),
                    None => initial_table_column_stats(fcs),
                };
                table_col_stats.insert(fcs.column_id, merged);
            }
        }

        if !all_pv_file_ids.is_empty() {
            tx.execute(
                &sql::insert_file_partition_values_sql(&quoted_schema),
                &[
                    &all_pv_file_ids,
                    &all_pv_table_ids,
                    &all_pv_key_indices,
                    &all_pv_values,
                ],
            )
            .await
            .context("direct catalog insert_file_partition_values failed")?;
        }

        if !all_fcs_file_ids.is_empty() {
            tx.execute(
                &sql::insert_file_column_stats_sql(&quoted_schema),
                &[
                    &all_fcs_file_ids,
                    &all_fcs_table_ids,
                    &all_fcs_col_ids,
                    &all_fcs_sizes,
                    &all_fcs_val_counts,
                    &all_fcs_null_counts,
                    &all_fcs_mins,
                    &all_fcs_maxs,
                    &all_fcs_nans,
                    &all_fcs_min_exact,
                    &all_fcs_max_exact,
                ],
            )
            .await
            .context("direct catalog insert_file_column_stats failed")?;
        }

        // 10. Upsert table_stats and replace table_column_stats atomically.
        if has_table_stats {
            tx.execute(
                &sql::update_table_stats_sql(&quoted_schema),
                &[&table_id, &total_records, &next_row_id, &total_bytes],
            )
            .await
            .context("direct catalog update_table_stats failed")?;
        } else {
            tx.execute(
                &sql::insert_table_stats_sql(&quoted_schema),
                &[&table_id, &total_records, &next_row_id, &total_bytes],
            )
            .await
            .context("direct catalog insert_table_stats failed")?;
        }

        tx.execute(
            &sql::delete_table_column_stats_sql(&quoted_schema),
            &[&table_id],
        )
        .await
        .context("direct catalog delete_table_column_stats failed")?;

        if !table_col_stats.is_empty() {
            let rows: Vec<&TableColumnStatsRow> = table_col_stats.values().collect();
            let t_ids: Vec<i64> = vec![table_id; rows.len()];
            let c_ids: Vec<i64> = rows.iter().map(|r| r.column_id).collect();
            let c_null: Vec<Option<bool>> = rows.iter().map(|r| r.contains_null).collect();
            let c_nan: Vec<Option<bool>> = rows.iter().map(|r| r.contains_nan).collect();
            let mins: Vec<Option<&str>> = rows.iter().map(|r| r.min_value.as_deref()).collect();
            let maxs: Vec<Option<&str>> = rows.iter().map(|r| r.max_value.as_deref()).collect();
            let extras: Vec<Option<&str>> = rows.iter().map(|r| r.extra_stats.as_deref()).collect();
            let min_ex: Vec<Option<bool>> = rows.iter().map(|r| r.min_is_exact).collect();
            let max_ex: Vec<Option<bool>> = rows.iter().map(|r| r.max_is_exact).collect();
            tx.execute(
                &sql::insert_table_column_stats_sql(&quoted_schema),
                &[
                    &t_ids, &c_ids, &c_null, &c_nan, &mins, &maxs, &extras, &min_ex, &max_ex,
                ],
            )
            .await
            .context("direct catalog insert_table_column_stats failed")?;
        }

        tx.commit().await.context("direct catalog COMMIT failed")?;

        Ok(DirectRegisterOutcome::Committed {
            snapshot_id: new_snapshot_id,
            files_registered: files.len(),
        })
    }
}

fn is_retryable_catalog_conflict(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        matches!(
            cause
                .downcast_ref::<tokio_postgres::Error>()
                .and_then(|pg| pg.code()),
            Some(
                &SqlState::UNIQUE_VIOLATION
                    | &SqlState::T_R_DEADLOCK_DETECTED
                    | &SqlState::T_R_SERIALIZATION_FAILURE
            )
        )
    })
}

fn resolve_partition_values(
    spec: Option<&PartitionSpec>,
    partition: Option<(i32, u32, u32)>,
    timestamp_col_id: Option<i64>,
    file_stats: &[FileColumnStatsRow],
) -> Option<Vec<(i64, String)>> {
    let Some(spec) = spec else {
        return Some(Vec::new());
    };
    if spec.keys.is_empty() {
        return Some(Vec::new());
    }
    let ts_col_id = timestamp_col_id?;
    let (year, month, day) = partition?;

    // Verify all timestamps in the file fall on the single UTC partition date.
    let ts_stats = file_stats.iter().find(|s| s.column_id == ts_col_id)?;
    let (Some(min_raw), Some(max_raw)) =
        (ts_stats.min_value.as_deref(), ts_stats.max_value.as_deref())
    else {
        return None;
    };
    let min_dt = DateTime::from_timestamp_nanos(parse_timestamp_ns(min_raw)?);
    let max_dt = DateTime::from_timestamp_nanos(parse_timestamp_ns(max_raw)?);
    use chrono::Datelike;
    if (min_dt.year(), min_dt.month(), min_dt.day()) != (year, month, day)
        || (max_dt.year(), max_dt.month(), max_dt.day()) != (year, month, day)
    {
        return None;
    }

    let mut out = Vec::with_capacity(spec.keys.len());
    for (idx, col_id, transform) in &spec.keys {
        if *col_id != ts_col_id {
            return None;
        }
        let value = match transform.as_str() {
            "year" => year.to_string(),
            "month" => month.to_string(),
            "day" => day.to_string(),
            _ => return None,
        };
        out.push((*idx, value));
    }
    Some(out)
}

fn build_name_mapping_entries(
    metadata: &ParquetMetaData,
    active_columns: &[ActiveColumn],
) -> Option<Vec<NameMappingEntry>> {
    let by_name: HashMap<&str, i64> = active_columns
        .iter()
        .map(|c| (c.column_name.as_str(), c.column_id))
        .collect();
    let root_fields = metadata.file_metadata().schema().get_fields();
    let mut entries = Vec::with_capacity(root_fields.len());
    for (idx, field) in root_fields.iter().enumerate() {
        let name = field.name();
        let target_field_id = *by_name.get(name)?;
        entries.push(NameMappingEntry {
            column_id: idx as i64,
            source_name: name.to_string(),
            target_field_id,
            parent_column: None,
            is_partition: false,
        });
    }
    Some(entries)
}

#[derive(Debug, Clone)]
enum TypedStat {
    Varchar(String),
    Int32(i32),
    Int64(i64),
    Float64(f64),
    Boolean(bool),
    TimestampNs(i64),
    Date(i32),
}

impl TypedStat {
    fn cmp_value(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Self::Varchar(a), Self::Varchar(b)) => Some(a.cmp(b)),
            (Self::Int32(a), Self::Int32(b)) => Some(a.cmp(b)),
            (Self::Int64(a), Self::Int64(b)) => Some(a.cmp(b)),
            (Self::Float64(a), Self::Float64(b)) => a.partial_cmp(b),
            (Self::Boolean(a), Self::Boolean(b)) => Some(a.cmp(b)),
            (Self::TimestampNs(a), Self::TimestampNs(b)) => Some(a.cmp(b)),
            (Self::Date(a), Self::Date(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    fn format_ducklake(&self) -> String {
        match self {
            Self::Varchar(v) => v.clone(),
            Self::Int32(v) => v.to_string(),
            Self::Int64(v) => v.to_string(),
            Self::Float64(v) => v.to_string(),
            Self::Boolean(v) => v.to_string(),
            Self::TimestampNs(ns) => format_timestamp_ns(*ns),
            Self::Date(days) => format_date32(*days),
        }
    }

    fn parse_ducklake(col_type: &str, raw: &str) -> Option<Self> {
        match col_type {
            "varchar" => Some(Self::Varchar(raw.to_string())),
            "int32" => raw.parse::<i32>().ok().map(Self::Int32),
            "int64" => raw.parse::<i64>().ok().map(Self::Int64),
            "float64" => raw.parse::<f64>().ok().map(Self::Float64),
            "boolean" => raw.parse::<bool>().ok().map(Self::Boolean),
            "timestamp_ns" => parse_timestamp_ns(raw).map(Self::TimestampNs),
            "date" => parse_date32(raw).map(Self::Date),
            _ => None,
        }
    }
}

fn format_timestamp_ns(ns: i64) -> String {
    let dt = DateTime::from_timestamp_nanos(ns);
    let base = dt.format("%Y-%m-%d %H:%M:%S");
    let subsec = dt.nanosecond();
    if subsec == 0 {
        base.to_string()
    } else {
        let frac = format!("{subsec:09}");
        let trimmed = frac.trim_end_matches('0');
        format!("{base}.{trimmed}")
    }
}

fn parse_timestamp_ns(raw: &str) -> Option<i64> {
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f") {
        return dt.and_utc().timestamp_nanos_opt();
    }
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S") {
        return dt.and_utc().timestamp_nanos_opt();
    }
    None
}

fn format_date32(days: i32) -> String {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("unix epoch valid");
    let date = epoch + chrono::TimeDelta::days(i64::from(days));
    date.format("%Y-%m-%d").to_string()
}

fn parse_date32(raw: &str) -> Option<i32> {
    let date = NaiveDate::parse_from_str(raw, "%Y-%m-%d").ok()?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
    i32::try_from((date - epoch).num_days()).ok()
}

fn extract_file_column_stats(
    metadata: &ParquetMetaData,
    active_columns: &[ActiveColumn],
) -> Option<Vec<FileColumnStatsRow>> {
    let schema_descr = metadata.file_metadata().schema_descr();
    let mut leaf_by_root_name: HashMap<&str, usize> = HashMap::new();
    let mut root_leaf_counts: HashMap<&str, usize> = HashMap::new();
    for (leaf_idx, col_descr) in schema_descr.columns().iter().enumerate() {
        let root_name = col_descr.path().parts().first()?.as_str();
        *root_leaf_counts.entry(root_name).or_insert(0) += 1;
        leaf_by_root_name.entry(root_name).or_insert(leaf_idx);
    }

    let total_rows = metadata.file_metadata().num_rows();
    let mut rows = Vec::with_capacity(active_columns.len());

    for col in active_columns {
        if col.column_type == "variant" {
            rows.push(FileColumnStatsRow {
                column_id: col.column_id,
                column_size_bytes: 0,
                value_count: None,
                null_count: None,
                min_value: None,
                max_value: None,
                contains_nan: None,
                min_is_exact: None,
                max_is_exact: None,
            });
            continue;
        }

        let Some(&leaf_count) = root_leaf_counts.get(col.column_name.as_str()) else {
            // Column exists in table (e.g. newly promoted) but absent from this Parquet file.
            rows.push(FileColumnStatsRow {
                column_id: col.column_id,
                column_size_bytes: 0,
                value_count: Some(0),
                null_count: Some(total_rows),
                min_value: None,
                max_value: None,
                contains_nan: None,
                min_is_exact: None,
                max_is_exact: None,
            });
            continue;
        };
        if leaf_count != 1 {
            return None;
        }
        let leaf_idx = *leaf_by_root_name.get(col.column_name.as_str())?;

        let mut col_size_bytes = 0i64;
        let mut null_count = 0i64;
        let mut has_null_count = true;
        let mut min_acc: Option<(TypedStat, bool)> = None;
        let mut max_acc: Option<(TypedStat, bool)> = None;
        let mut stats_valid = true;
        let mut contains_nan: Option<bool> = None;

        for rg in metadata.row_groups() {
            let chunk = rg.column(leaf_idx);
            col_size_bytes += chunk.compressed_size();
            let Some(stats) = chunk.statistics() else {
                has_null_count = false;
                stats_valid = false;
                continue;
            };
            match stats.null_count_opt() {
                Some(nc) => null_count += nc as i64,
                None => has_null_count = false,
            }
            if !stats_valid {
                continue;
            }
            if stats.min_bytes_opt().is_none() || stats.max_bytes_opt().is_none() {
                let rg_all_null = stats.null_count_opt() == Some(rg.num_rows() as u64);
                if !rg_all_null {
                    stats_valid = false;
                    if col.column_type == "float64" && contains_nan == Some(false) {
                        contains_nan = None;
                    }
                }
                continue;
            }
            let min_exact = stats.min_is_exact();
            let max_exact = stats.max_is_exact();
            let (rg_min, rg_max) = match (col.column_type.as_str(), stats) {
                ("varchar", Statistics::ByteArray(s)) => {
                    let min_s = std::str::from_utf8(s.min_bytes_opt()?).ok()?.to_string();
                    let max_s = std::str::from_utf8(s.max_bytes_opt()?).ok()?.to_string();
                    (TypedStat::Varchar(min_s), TypedStat::Varchar(max_s))
                }
                ("int32", Statistics::Int32(s)) => (
                    TypedStat::Int32(*s.min_opt()?),
                    TypedStat::Int32(*s.max_opt()?),
                ),
                ("int64", Statistics::Int64(s)) => (
                    TypedStat::Int64(*s.min_opt()?),
                    TypedStat::Int64(*s.max_opt()?),
                ),
                ("timestamp_ns", Statistics::Int64(s)) => (
                    TypedStat::TimestampNs(*s.min_opt()?),
                    TypedStat::TimestampNs(*s.max_opt()?),
                ),
                ("date", Statistics::Int32(s)) => (
                    TypedStat::Date(*s.min_opt()?),
                    TypedStat::Date(*s.max_opt()?),
                ),
                ("float64", Statistics::Double(s)) => {
                    let lo = *s.min_opt()?;
                    let hi = *s.max_opt()?;
                    if lo.is_nan() || hi.is_nan() {
                        contains_nan = Some(true);
                        stats_valid = false;
                        continue;
                    }
                    contains_nan.get_or_insert(false);
                    (TypedStat::Float64(lo), TypedStat::Float64(hi))
                }
                ("boolean", Statistics::Boolean(s)) => (
                    TypedStat::Boolean(*s.min_opt()?),
                    TypedStat::Boolean(*s.max_opt()?),
                ),
                _ => return None,
            };

            min_acc = Some(match min_acc {
                None => (rg_min, min_exact),
                Some((cur, cur_ex)) => match rg_min.cmp_value(&cur)? {
                    std::cmp::Ordering::Less => (rg_min, min_exact),
                    std::cmp::Ordering::Equal => (cur, cur_ex && min_exact),
                    std::cmp::Ordering::Greater => (cur, cur_ex),
                },
            });
            max_acc = Some(match max_acc {
                None => (rg_max, max_exact),
                Some((cur, cur_ex)) => match rg_max.cmp_value(&cur)? {
                    std::cmp::Ordering::Greater => (rg_max, max_exact),
                    std::cmp::Ordering::Equal => (cur, cur_ex && max_exact),
                    std::cmp::Ordering::Less => (cur, cur_ex),
                },
            });
        }

        let (value_count, null_count_opt) = if has_null_count {
            (Some((total_rows - null_count).max(0)), Some(null_count))
        } else {
            (None, None)
        };

        let (min_value, min_is_exact) = if stats_valid {
            match min_acc {
                Some((v, ex)) => (Some(v.format_ducklake()), Some(ex)),
                None => (None, None),
            }
        } else {
            (None, None)
        };
        let (max_value, max_is_exact) = if stats_valid {
            match max_acc {
                Some((v, ex)) => (Some(v.format_ducklake()), Some(ex)),
                None => (None, None),
            }
        } else {
            (None, None)
        };

        rows.push(FileColumnStatsRow {
            column_id: col.column_id,
            column_size_bytes: col_size_bytes,
            value_count,
            null_count: null_count_opt,
            min_value,
            max_value,
            contains_nan,
            min_is_exact,
            max_is_exact,
        });
    }

    Some(rows)
}

fn initial_table_column_stats(fcs: &FileColumnStatsRow) -> TableColumnStatsRow {
    TableColumnStatsRow {
        column_id: fcs.column_id,
        contains_null: fcs.null_count.map(|nc| nc > 0),
        contains_nan: fcs.contains_nan,
        min_value: fcs.min_value.clone(),
        max_value: fcs.max_value.clone(),
        extra_stats: None,
        min_is_exact: fcs.min_is_exact,
        max_is_exact: fcs.max_is_exact,
    }
}

fn merge_table_column_stats(
    existing: &TableColumnStatsRow,
    fcs: &FileColumnStatsRow,
    col_type: &str,
) -> TableColumnStatsRow {
    if col_type == "variant" {
        return existing.clone();
    }
    let contains_null = match (existing.contains_null, fcs.null_count.map(|nc| nc > 0)) {
        (Some(a), Some(b)) => Some(a || b),
        (Some(true), None) | (None, Some(true)) => Some(true),
        _ => None,
    };
    let contains_nan = match (existing.contains_nan, fcs.contains_nan) {
        (Some(a), Some(b)) => Some(a || b),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };

    let existing_all_null = existing.min_value.is_none()
        && existing.max_value.is_none()
        && existing.contains_null == Some(true);
    let incoming_all_null = fcs.value_count == Some(0);

    let (min_value, min_is_exact) = merge_bound(
        existing.min_value.as_deref(),
        existing.min_is_exact,
        existing_all_null,
        fcs.min_value.as_deref(),
        fcs.min_is_exact,
        incoming_all_null,
        col_type,
        true,
    );
    let (max_value, max_is_exact) = merge_bound(
        existing.max_value.as_deref(),
        existing.max_is_exact,
        existing_all_null,
        fcs.max_value.as_deref(),
        fcs.max_is_exact,
        incoming_all_null,
        col_type,
        false,
    );

    TableColumnStatsRow {
        column_id: existing.column_id,
        contains_null,
        contains_nan,
        min_value,
        max_value,
        extra_stats: existing.extra_stats.clone(),
        min_is_exact,
        max_is_exact,
    }
}

#[allow(clippy::too_many_arguments)]
fn merge_bound(
    a_raw: Option<&str>,
    a_exact: Option<bool>,
    a_all_null: bool,
    b_raw: Option<&str>,
    b_exact: Option<bool>,
    b_all_null: bool,
    col_type: &str,
    pick_min: bool,
) -> (Option<String>, Option<bool>) {
    match (a_raw, b_raw) {
        (None, None) => (None, None),
        (Some(a), None) => {
            if b_all_null {
                (Some(a.to_string()), a_exact)
            } else {
                (None, None)
            }
        }
        (None, Some(b)) => {
            if a_all_null {
                (Some(b.to_string()), b_exact)
            } else {
                (None, None)
            }
        }
        (Some(a), Some(b)) => {
            let Some(ta) = TypedStat::parse_ducklake(col_type, a) else {
                return (None, None);
            };
            let Some(tb) = TypedStat::parse_ducklake(col_type, b) else {
                return (None, None);
            };
            let Some(ord) = ta.cmp_value(&tb) else {
                return (None, None);
            };
            let pick_a = if pick_min {
                ord == std::cmp::Ordering::Less
            } else {
                ord == std::cmp::Ordering::Greater
            };
            if ord == std::cmp::Ordering::Equal {
                let ex = match (a_exact, b_exact) {
                    (Some(x), Some(y)) => Some(x && y),
                    _ => None,
                };
                (Some(a.to_string()), ex)
            } else if pick_a {
                (Some(a.to_string()), a_exact)
            } else {
                (Some(b.to_string()), b_exact)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_timestamp_ns_trims_trailing_zeros_like_duckdb() {
        assert_eq!(
            format_timestamp_ns(1_796_638_016_304_971_008),
            "2026-12-07 10:06:56.304971008"
        );
        assert_eq!(
            format_timestamp_ns(1_764_790_000_000_000_000),
            "2025-12-03 19:26:40"
        );
        assert_eq!(
            format_timestamp_ns(1_764_790_000_500_000_000),
            "2025-12-03 19:26:40.5"
        );
    }

    #[test]
    fn merge_table_column_stats_preserves_exactness_and_extremes() {
        let existing = TableColumnStatsRow {
            column_id: 1,
            contains_null: Some(false),
            contains_nan: None,
            min_value: Some("200".to_string()),
            max_value: Some("400".to_string()),
            extra_stats: None,
            min_is_exact: Some(true),
            max_is_exact: Some(true),
        };
        let incoming = FileColumnStatsRow {
            column_id: 1,
            column_size_bytes: 120,
            value_count: Some(10),
            null_count: Some(2),
            min_value: Some("50".to_string()),
            max_value: Some("500".to_string()),
            contains_nan: None,
            min_is_exact: Some(true),
            max_is_exact: Some(true),
        };
        let merged = merge_table_column_stats(&existing, &incoming, "int32");
        assert_eq!(merged.contains_null, Some(true));
        assert_eq!(merged.min_value.as_deref(), Some("50"));
        assert_eq!(merged.max_value.as_deref(), Some("500"));
        assert_eq!(merged.min_is_exact, Some(true));
        assert_eq!(merged.max_is_exact, Some(true));
    }

    #[test]
    fn merge_table_column_stats_clears_bounds_when_non_null_file_has_unknown_stats() {
        let existing = TableColumnStatsRow {
            column_id: 1,
            contains_null: Some(false),
            contains_nan: None,
            min_value: Some("10".to_string()),
            max_value: Some("20".to_string()),
            extra_stats: None,
            min_is_exact: Some(true),
            max_is_exact: Some(true),
        };
        let all_null_file = FileColumnStatsRow {
            column_id: 1,
            column_size_bytes: 56,
            value_count: Some(0),
            null_count: Some(5),
            min_value: None,
            max_value: None,
            contains_nan: None,
            min_is_exact: None,
            max_is_exact: None,
        };
        let merged_all_null = merge_table_column_stats(&existing, &all_null_file, "int32");
        assert_eq!(merged_all_null.contains_null, Some(true));
        assert_eq!(merged_all_null.min_value.as_deref(), Some("10"));
        assert_eq!(merged_all_null.max_value.as_deref(), Some("20"));

        let unknown_non_null_file = FileColumnStatsRow {
            column_id: 1,
            column_size_bytes: 100,
            value_count: Some(5),
            null_count: Some(0),
            min_value: None,
            max_value: None,
            contains_nan: None,
            min_is_exact: None,
            max_is_exact: None,
        };
        let merged_unknown = merge_table_column_stats(&existing, &unknown_non_null_file, "int32");
        assert_eq!(merged_unknown.min_value, None);
        assert_eq!(merged_unknown.max_value, None);
        assert_eq!(merged_unknown.min_is_exact, None);
        assert_eq!(merged_unknown.max_is_exact, None);
    }

    fn test_pg_metadata_path() -> String {
        std::env::var("SPLAKE_TEST_PG_METADATA_PATH").unwrap_or_else(|_| {
            "host=127.0.0.1 port=5432 dbname=ducklake user=ducklake password=ducklake".to_string()
        })
    }

    async fn setup_ducklake_scope(
        schema_name: &str,
        data_dir: &std::path::Path,
        metadata_path: &str,
    ) -> (PhysicalScope, duckdb::Connection) {
        let mut config = crate::config::Config::default();
        config.ducklake.metadata_path = metadata_path.to_string();
        config.ducklake.metadata_schema = schema_name.to_string();
        config.ducklake.catalog_alias = "dl".to_string();
        config.ducklake.data_path = data_dir.to_string_lossy().to_string();
        config.ducklake.data_inlining_row_limit = Some(0);
        let scope = PhysicalScope::from_ducklake(&config.ducklake);

        let conn = crate::storage::ducklake::open_attached_from_config(&config.ducklake, Some(0));
        crate::storage::ducklake::DuckLakeWriter::ensure_schema_for(&conn, &scope)
            .expect("ensure schema");
        crate::storage::ducklake::DuckLakeWriter::ensure_table_with_conn(
            &conn, &scope, "traces", None,
        )
        .expect("ensure traces");
        crate::storage::ducklake::DuckLakeWriter::ensure_table_with_conn(
            &conn, &scope, "logs", None,
        )
        .expect("ensure logs");
        (scope, conn)
    }

    async fn dump_catalog_tables(pool: &Pool, schema_name: &str) -> serde_json::Value {
        let client = pool.get().await.expect("pg client");
        let dump_sql = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/integration/sql/direct_register_parity_dump.sql"
        ))
        .replace("{{schema}}", &quote_pg_ident(schema_name));
        let row = client
            .query_one(&dump_sql, &[])
            .await
            .expect("dump catalog");
        let raw: String = row.get(0);
        serde_json::from_str(&raw.replace(schema_name, "<schema>")).expect("parse catalog json")
    }

    #[tokio::test]
    #[ignore = "requires local ducklake-postgres; run with --ignored"]
    async fn golden_differential_matches_ducklake_add_data_files_across_all_catalog_tables() {
        let metadata_path = test_pg_metadata_path();
        let registrar = DirectCatalogRegistrar::from_metadata_path(&metadata_path, 4)
            .expect("build direct registrar");
        if registrar.pool.get().await.is_err() {
            panic!("local ducklake-postgres is required for golden catalog parity test");
        }

        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let schema_a = format!("dl_parity_duckdb_{}", &suffix[..12]);
        let schema_b = format!("dl_parity_direct_{}", &suffix[..12]);

        let (scope_a, conn_a) = setup_ducklake_scope(&schema_a, dir_a.path(), &metadata_path).await;
        let (scope_b, _conn_b) =
            setup_ducklake_scope(&schema_b, dir_b.path(), &metadata_path).await;

        let trace_schema = crate::storage::schema::tables::TraceTable::schema();
        // Flush 1: 2 spans on 2026-12-06 with nulls, long >64B strings, float64, int32, int64, VARIANT.
        let mut s1 = crate::session_summary::test_span::span_at("sess-001", 1_796_550_000);
        s1.span_id = "span-1".into();
        s1.http_request_body = Some("a".repeat(200));
        s1.http_response_body = Some("b".repeat(200));
        s1.http_response_status_code = Some(200);
        s1.attributes
            .insert("gen_ai.usage.input_tokens".into(), "100".into());
        s1.attributes
            .insert("gen_ai.usage.cost".into(), "0.0125".into());
        s1.attributes.insert("http.method".into(), "POST".into());

        let mut s2 = crate::session_summary::test_span::span_at("sess-002", 1_796_550_010);
        s2.span_id = "span-2".into();
        s2.parent_span_id = Some("span-1".into());
        s2.http_request_body = Some("z".repeat(200));
        s2.http_response_status_code = Some(500);
        s2.attributes
            .insert("gen_ai.usage.input_tokens".into(), "500".into());
        s2.attributes
            .insert("gen_ai.usage.cost".into(), "0.25".into());

        // Flush 2: span on 2026-12-07 to verify table_stats + table_column_stats merging and mapping reuse.
        let mut s3 = crate::session_summary::test_span::span_at("sess-003", 1_796_636_400);
        s3.span_id = "span-3".into();
        s3.http_response_status_code = Some(201);
        s3.attributes
            .insert("gen_ai.usage.input_tokens".into(), "250".into());
        s3.attributes
            .insert("gen_ai.usage.cost".into(), "0.05".into());

        let batch1 = crate::models::Span::to_record_batches_by_date(vec![s1, s2], &trace_schema)
            .expect("batch1");
        let batch2 = crate::models::Span::to_record_batches_by_date(vec![s3], &trace_schema)
            .expect("batch2");

        for (idx, batch) in [
            batch1.into_iter().next().unwrap(),
            batch2.into_iter().next().unwrap(),
        ]
        .into_iter()
        .enumerate()
        {
            let encoded = crate::storage::ducklake::direct_parquet::encode_otlp_variant_parquet(
                "traces", &batch, 1,
            )
            .expect("encode traces");
            let (year, month, day) = encoded.partition.expect("partition");
            let table_rel = format!("year={year:04}/month={month}/day={day}/parity-{idx}.parquet");

            let path_a = dir_a.path().join(&schema_a).join("traces").join(&table_rel);
            std::fs::create_dir_all(path_a.parent().unwrap()).unwrap();
            std::fs::write(&path_a, &encoded.bytes).unwrap();

            let path_b = dir_b.path().join(&schema_b).join("traces").join(&table_rel);
            std::fs::create_dir_all(path_b.parent().unwrap()).unwrap();
            std::fs::write(&path_b, &encoded.bytes).unwrap();

            let add_sql = crate::sql::writer::add_data_files_sql(
                scope_a.attach_alias(),
                scope_a.pg_namespace(),
                "traces",
                path_a.to_string_lossy().as_ref(),
            );
            conn_a
                .execute_batch(&add_sql)
                .expect("ducklake_add_data_files");

            let uploaded = UploadedParquet {
                file_uri: path_b.to_string_lossy().to_string(),
                table_relative_path: table_rel,
                partition: encoded.partition,
                file_size_bytes: encoded.bytes.len() as i64,
                footer_size: encoded.footer_size,
                metadata: encoded.metadata,
            };
            let outcome = registrar
                .register_files(&scope_b, "traces", &[uploaded])
                .await
                .expect("direct register");
            assert!(matches!(outcome, DirectRegisterOutcome::Committed { .. }));
        }

        let dump_a = dump_catalog_tables(&registrar.pool, &schema_a).await;
        let dump_b = dump_catalog_tables(&registrar.pool, &schema_b).await;

        for table in [
            "ducklake_snapshot",
            "ducklake_snapshot_changes",
            "ducklake_data_file",
            "ducklake_file_partition_value",
            "ducklake_file_column_stats",
            "ducklake_table_stats",
            "ducklake_table_column_stats",
            "ducklake_column_mapping",
            "ducklake_name_mapping",
        ] {
            assert_eq!(
                dump_b[table],
                dump_a[table],
                "catalog parity mismatch in {table}\ndirect: {}\nduckdb: {}",
                serde_json::to_string_pretty(&dump_b[table]).unwrap(),
                serde_json::to_string_pretty(&dump_a[table]).unwrap(),
            );
        }

        // Verify version-gate fallback does not mutate any catalog table.
        let before_fallback = dump_catalog_tables(&registrar.pool, &schema_b).await;
        let set_ver_sql = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/integration/sql/direct_register_set_version.sql"
        ))
        .replace("{{schema}}", &quote_pg_ident(&schema_b));
        registrar
            .pool
            .get()
            .await
            .unwrap()
            .execute(&set_ver_sql, &[&"99.0"])
            .await
            .unwrap();
        let encoded_dummy = crate::storage::ducklake::direct_parquet::encode_otlp_variant_parquet(
            "traces",
            &crate::models::Span::to_record_batches_by_date(
                vec![crate::session_summary::test_span::span_at(
                    "sess-fb",
                    1_796_636_400,
                )],
                &trace_schema,
            )
            .unwrap()[0],
            1,
        )
        .unwrap();
        let outcome = registrar
            .register_files(
                &scope_b,
                "traces",
                &[UploadedParquet {
                    file_uri: "unused".into(),
                    table_relative_path: "year=2026/month=12/day=7/unused.parquet".into(),
                    partition: encoded_dummy.partition,
                    file_size_bytes: encoded_dummy.bytes.len() as i64,
                    footer_size: encoded_dummy.footer_size,
                    metadata: encoded_dummy.metadata,
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            outcome,
            DirectRegisterOutcome::Fallback("unsupported_ducklake_version")
        );
        let after_fallback = dump_catalog_tables(&registrar.pool, &schema_b).await;
        assert_eq!(after_fallback, before_fallback);
    }

    /// Codex R3 NEW P1-16: Wrapping a `tokio_postgres::Error` during `insert_data_file` MUST
    /// preserve the typed PostgreSQL error in the `anyhow::Error` chain so retryable SQLSTATEs
    /// (`23505`, `40P01`, `40001`) remain classified as retryable while surfacing `db.message()`.
    #[tokio::test]
    async fn codex_r3_p1_16_insert_data_file_error_preserves_retryable_sqlstate_source() {
        let cfg = crate::config::Config::default();
        let dsn = &cfg.ducklake.metadata_path;
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect local pg");
        tokio::spawn(async move {
            let _ = connection.await;
        });

        for (sqlstate, expect_retryable) in [
            ("23505", true),
            ("40P01", true),
            ("40001", true),
            ("P0001", false),
        ] {
            let pg_err = client
                .batch_execute(&format!(
                    "DO $$ BEGIN RAISE EXCEPTION 'sim_{sqlstate}' USING ERRCODE = '{sqlstate}'; END $$;"
                ))
                .await
                .expect_err("expected raised PG error");
            let detail = pg_err
                .as_db_error()
                .map(|db| format!("{}: {}", db.code().code(), db.message()))
                .unwrap_or_else(|| pg_err.to_string());
            let wrapped = anyhow::Error::new(pg_err)
                .context(format!("direct catalog insert_data_file failed: {detail}"));
            assert!(
                format!("{wrapped:#}").contains(&format!("sim_{sqlstate}")),
                "wrapped error must surface db.message() for {sqlstate}: {wrapped:#}"
            );
            assert_eq!(
                is_retryable_catalog_conflict(&wrapped),
                expect_retryable,
                "is_retryable_catalog_conflict mismatch for SQLSTATE {sqlstate}"
            );
        }
    }
}
