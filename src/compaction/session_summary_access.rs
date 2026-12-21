//! Internal DuckDB access for session-summary maintenance.
//!
//! Reducers are maintenance work, not a second application-facing DuckDB
//! access mode. Only `MaintenanceEngine` reaches these helpers.

#[cfg(test)]
use crate::config::Config;
use crate::session_summary::SummaryRow;
use crate::storage::ducklake::CatalogPool;
use crate::storage::ducklake::PhysicalScope;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};

#[cfg(test)]
use crate::storage::ducklake::DuckLakeAccess;
#[cfg(test)]
use duckdb::Connection;

/// Open and prepare a physical-scope maintenance connection without attaching.
/// Used by object-store configuration tests.
#[cfg(test)]
pub(crate) fn prepare_session_summary_duckdb(
    config: &Config,
    scope: &PhysicalScope,
) -> Result<Connection> {
    let access = DuckLakeAccess::Physical(scope.clone());
    crate::storage::ducklake::DuckLakeSessionFactory::new(config)
        .open(
            &access,
            crate::storage::ducklake::DuckLakeSessionKind::Maintenance,
        )
        .context("open duckdb for session_summary reduce")
}

fn map_duck_row(row: &duckdb::Row<'_>) -> duckdb::Result<SummaryRow> {
    Ok(SummaryRow {
        session_id: row.get(0)?,
        start_time_ns: row.get(1)?,
        end_time_ns: row.get(2)?,
        observation_count: row.get::<_, Option<i64>>(3)?.unwrap_or(0),
        error_count: row.get::<_, Option<i64>>(4)?.unwrap_or(0),
        input_tokens: row.get(5)?,
        output_tokens: row.get(6)?,
        total_tokens: row.get(7)?,
        total_cost: row.get(8)?,
        agent_name: row.get(9)?,
        user_id: row.get(10)?,
        model_name: row.get(11)?,
    })
}

fn aggregate_sql(
    scope: &PhysicalScope,
    session_ids: Option<&[String]>,
    workspace_id: Option<&str>,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Result<String> {
    let from_table = crate::storage::ducklake::ducklake_qualified_table_name(scope, "traces");
    match session_ids {
        Some(ids) if workspace_id.is_some() => Ok(
            crate::sql::session_summary::compile_session_summary_reduce_sql_for_workspace(
                &from_table,
                ids,
                workspace_id.expect("checked above"),
                from,
                to,
            )?,
        ),
        Some(ids) => Ok(
            crate::sql::session_summary::compile_session_summary_reduce_sql(
                &from_table,
                ids,
                from,
                to,
            )?,
        ),
        None => Ok(
            crate::sql::session_summary::compile_session_summary_rebuild_sql_for_workspace(
                &from_table,
                workspace_id,
                from,
                to,
            )?,
        ),
    }
}

/// Execute the promoted-only session aggregate on the catalog pool's dedicated session-summary lane.
pub(crate) async fn aggregate_sessions_from_lake_pooled(
    pool: &std::sync::Arc<CatalogPool>,
    scope: &PhysicalScope,
    session_ids: Option<&[String]>,
    workspace_id: Option<&str>,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Result<Vec<SummaryRow>> {
    aggregate_sessions_from_lake_pooled_cancellable(
        pool,
        scope,
        session_ids,
        workspace_id,
        from,
        to,
        None,
    )
    .await
}

pub(crate) async fn aggregate_sessions_from_lake_pooled_cancellable(
    pool: &std::sync::Arc<CatalogPool>,
    scope: &PhysicalScope,
    session_ids: Option<&[String]>,
    workspace_id: Option<&str>,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    cancel_token: Option<crate::storage::ducklake::QueryCancelToken>,
) -> Result<Vec<SummaryRow>> {
    let from_table = crate::storage::ducklake::ducklake_qualified_table_name(scope, "traces");
    let sql = aggregate_sql(scope, session_ids, workspace_id, from, to)?;
    let (rows, _cold, _elapsed) = pool
        .with_session_summary_cancellable(cancel_token, move |conn| {
            let vis_cols = crate::sql::probe_traces_visibility_columns(conn, &from_table)
                .context("probe traces visibility columns")?;
            let sql = crate::sql::specialize_observation_visibility_sql(&sql, vis_cols);
            let mut stmt =
                crate::sql::prepare_checked(conn, &sql).context("prepare aggregate SQL")?;
            stmt.query_map([], map_duck_row)
                .context("query aggregate")?
                .collect::<std::result::Result<Vec<_>, _>>()
                .context("map aggregate rows")
        })
        .await?;
    Ok(rows)
}
