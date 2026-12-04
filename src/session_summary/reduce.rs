//! Claim dirty → full session bounds → lake aggregate → UPSERT → ack.

use crate::config::Config;
use crate::storage::ducklake::PhysicalScope;
use crate::workspace::quote_pg_ident;
use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use tracing::warn;

const LOAD_SUMMARY_BOUNDS_SQL: &str =
    include_str!("../sql/session_summary/load_summary_bounds.sql");
const LOAD_WORKSPACE_SUMMARY_BOUNDS_SQL: &str =
    include_str!("../sql/session_summary/load_workspace_summary_bounds.sql");

/// One claimed dirty row with its PostgreSQL-maintained acknowledgement generation.
#[derive(Debug, Clone)]
pub struct DirtyClaim {
    pub session_id: String,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub updated_at: DateTime<Utc>,
    pub generation: i64,
    pub claim_token: String,
}

/// One absolute summary row ready for UPSERT.
#[derive(Debug, Clone)]
pub struct SummaryRow {
    pub session_id: String,
    pub start_time_ns: i64,
    pub end_time_ns: Option<i64>,
    pub observation_count: i64,
    pub error_count: i64,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub total_cost: Option<f64>,
    pub agent_name: Option<String>,
    pub user_id: Option<String>,
    pub model_name: Option<String>,
}

/// Full event-time range for replacing a session summary after dirty writes.
pub fn compute_reduce_bounds(
    dirty_min: DateTime<Utc>,
    dirty_max: DateTime<Utc>,
    summary_start: Option<DateTime<Utc>>,
    summary_end: Option<DateTime<Utc>>,
) -> (DateTime<Utc>, DateTime<Utc>) {
    let from = summary_start.map(|s| s.min(dirty_min)).unwrap_or(dirty_min);
    let to = summary_end.map(|s| s.max(dirty_max)).unwrap_or(dirty_max);
    (from, to)
}

/// Union of per-session windows for one DuckLake GROUP BY.
pub fn batch_reduce_window(
    claims: &[DirtyClaim],
    summary_bounds: &std::collections::HashMap<String, (i64, Option<i64>)>,
) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
    if claims.is_empty() {
        return None;
    }
    let mut batch_from = None;
    let mut batch_to = None;
    for c in claims {
        let bounds = summary_bounds
            .get(&c.session_id)
            .copied()
            .map(|(start, end)| {
                (
                    crate::models::event_time::from_ns(start),
                    end.map(crate::models::event_time::from_ns),
                )
            });
        let (from, to) = compute_reduce_bounds(
            crate::models::event_time::from_ns(c.min_ts_ns),
            crate::models::event_time::from_ns(c.max_ts_ns),
            bounds.map(|(start, _)| start),
            bounds.and_then(|(_, end)| end),
        );
        batch_from = Some(match batch_from {
            Some(f) if f < from => f,
            _ => from,
        });
        batch_to = Some(match batch_to {
            Some(t) if t > to => t,
            _ => to,
        });
    }
    Some((batch_from?, batch_to?))
}

#[allow(dead_code)]
pub async fn claim_dirty(
    pool: &Pool,
    metadata_schema: &str,
    limit: u64,
    claim_ttl: std::time::Duration,
) -> Result<(Vec<DirtyClaim>, DateTime<Utc>)> {
    claim_dirty_scoped(pool, metadata_schema, None, limit, claim_ttl).await
}

pub async fn claim_dirty_for_workspace(
    pool: &Pool,
    metadata_schema: &str,
    workspace_id: &str,
    limit: u64,
    claim_ttl: std::time::Duration,
) -> Result<(Vec<DirtyClaim>, DateTime<Utc>)> {
    claim_dirty_scoped(pool, metadata_schema, Some(workspace_id), limit, claim_ttl).await
}

async fn claim_dirty_scoped(
    pool: &Pool,
    metadata_schema: &str,
    workspace_id: Option<&str>,
    limit: u64,
    claim_ttl: std::time::Duration,
) -> Result<(Vec<DirtyClaim>, DateTime<Utc>)> {
    let mut client = pool.get().await.context("claim_dirty pool")?;
    let tx = client
        .transaction()
        .await
        .context("claim dirty transaction")?;
    let schema = quote_pg_ident(metadata_schema);
    // Use the catalog clock for both dirty writes and this acknowledgement
    // boundary. Application clocks can differ across ingest replicas.
    let snapshot: DateTime<Utc> = tx
        .query_one("SELECT clock_timestamp()", &[])
        .await
        .context("read dirty claim snapshot")?
        .get(0);
    let token = uuid::Uuid::new_v4().to_string();
    let ttl_secs = claim_ttl.as_secs().max(1) as i64;
    let limit = limit.min(i64::MAX as u64) as i64;
    let rows = if let Some(workspace_id) = workspace_id {
        tx.query(
            &format!(
                "WITH picked AS (SELECT workspace_id, session_id FROM {schema}.session_summary_dirty \
                 WHERE workspace_id = $1 AND (claim_until IS NULL OR claim_until <= now()) \
                 ORDER BY min_ts_ns ASC, updated_at ASC LIMIT $2 FOR UPDATE SKIP LOCKED) \
                 UPDATE {schema}.session_summary_dirty d SET claim_holder = $3, \
                 claim_until = now() + ($4::bigint * INTERVAL '1 second') \
                 FROM picked WHERE d.workspace_id = picked.workspace_id AND d.session_id = picked.session_id \
                 RETURNING d.session_id, d.min_ts_ns, d.max_ts_ns, d.updated_at, d.generation"
            ),
            &[&workspace_id, &limit, &token, &ttl_secs],
        )
        .await
    } else {
        tx.query(
            &format!(
                "WITH picked AS (SELECT session_id FROM {schema}.session_summary_dirty \
                 WHERE claim_until IS NULL OR claim_until <= now() \
                 ORDER BY min_ts_ns ASC, updated_at ASC LIMIT $1 FOR UPDATE SKIP LOCKED) \
                 UPDATE {schema}.session_summary_dirty d SET claim_holder = $2, \
                 claim_until = now() + ($3::bigint * INTERVAL '1 second') \
                 FROM picked WHERE d.session_id = picked.session_id \
                 RETURNING d.session_id, d.min_ts_ns, d.max_ts_ns, d.updated_at, d.generation"
            ),
            &[&limit, &token, &ttl_secs],
        )
        .await
    }
    .context("claim dirty rows")?;
    tx.commit().await.context("claim dirty commit")?;
    let claims = rows
        .into_iter()
        .map(|r| DirtyClaim {
            session_id: r.get(0),
            min_ts_ns: r.get(1),
            max_ts_ns: r.get(2),
            updated_at: r.get(3),
            generation: r.get(4),
            claim_token: token.clone(),
        })
        .collect();
    Ok((claims, snapshot))
}

#[allow(dead_code)]
pub async fn dirty_depth(pool: &Pool, metadata_schema: &str) -> Result<i64> {
    let client = pool.get().await.context("dirty_depth pool")?;
    let schema = quote_pg_ident(metadata_schema);
    let n: i64 = client
        .query_one(
            &format!("SELECT count(*)::bigint FROM {schema}.session_summary_dirty"),
            &[],
        )
        .await
        .context("dirty depth")?
        .get(0);
    Ok(n)
}

pub async fn dirty_depth_for_workspace(
    pool: &Pool,
    metadata_schema: &str,
    workspace_id: &str,
) -> Result<i64> {
    let client = pool.get().await.context("workspace dirty_depth pool")?;
    let schema = quote_pg_ident(metadata_schema);
    Ok(client
        .query_one(
            &format!(
                "SELECT count(*)::bigint FROM {schema}.session_summary_dirty WHERE workspace_id = $1"
            ),
            &[&workspace_id],
        )
        .await
        .context("workspace dirty depth")?
        .get(0))
}

#[allow(dead_code)]
pub async fn load_summary_bounds(
    pool: &Pool,
    metadata_schema: &str,
    session_ids: &[String],
) -> Result<std::collections::HashMap<String, (i64, Option<i64>)>> {
    let mut out = std::collections::HashMap::new();
    if session_ids.is_empty() {
        return Ok(out);
    }
    let client = pool.get().await.context("load summary bounds")?;
    let schema = quote_pg_ident(metadata_schema);
    let sql = LOAD_SUMMARY_BOUNDS_SQL.replace("{{schema_quoted}}", &schema);
    let ids = session_ids.to_vec();
    let statement = client
        .prepare_cached(&sql)
        .await
        .context("prepare load summary bounds")?;
    let rows = client
        .query(&statement, &[&ids])
        .await
        .context("load summary bounds")?;
    for r in rows {
        out.insert(r.get(0), (r.get(1), r.get(2)));
    }
    Ok(out)
}

pub async fn load_summary_bounds_for_workspace(
    pool: &Pool,
    metadata_schema: &str,
    workspace_id: &str,
    session_ids: &[String],
) -> Result<std::collections::HashMap<String, (i64, Option<i64>)>> {
    let mut out = std::collections::HashMap::new();
    if session_ids.is_empty() {
        return Ok(out);
    }
    let client = pool.get().await.context("load workspace summary bounds")?;
    let schema = quote_pg_ident(metadata_schema);
    let sql = LOAD_WORKSPACE_SUMMARY_BOUNDS_SQL.replace("{{schema_quoted}}", &schema);
    let ids = session_ids.to_vec();
    let statement = client
        .prepare_cached(&sql)
        .await
        .context("prepare load workspace summary bounds")?;
    for row in client
        .query(&statement, &[&workspace_id, &ids])
        .await
        .context("load workspace summary bounds")?
    {
        out.insert(row.get(0), (row.get(1), row.get(2)));
    }
    Ok(out)
}

#[allow(dead_code)]
pub async fn ack_dirty(
    pool: &Pool,
    metadata_schema: &str,
    claims: &[DirtyClaim],
    claim_token: &str,
) -> Result<u64> {
    ack_dirty_scoped(pool, metadata_schema, None, claims, claim_token).await
}

async fn ack_dirty_scoped(
    pool: &Pool,
    metadata_schema: &str,
    workspace_id: Option<&str>,
    claims: &[DirtyClaim],
    claim_token: &str,
) -> Result<u64> {
    if claims.is_empty() {
        return Ok(0);
    }
    let mut client = pool.get().await.context("ack dirty pool")?;
    let tx = client
        .transaction()
        .await
        .context("ack dirty transaction")?;
    let schema = quote_pg_ident(metadata_schema);
    let n = ack_dirty_in_transaction(&tx, &schema, workspace_id, claims, claim_token).await?;
    tx.commit().await.context("ack dirty commit")?;
    Ok(n)
}

async fn ack_dirty_in_transaction(
    tx: &deadpool_postgres::Transaction<'_>,
    schema: &str,
    workspace_id: Option<&str>,
    claims: &[DirtyClaim],
    claim_token: &str,
) -> Result<u64> {
    if claims.is_empty() {
        return Ok(0);
    }
    let ids: Vec<String> = claims.iter().map(|c| c.session_id.clone()).collect();
    let generations: Vec<i64> = claims.iter().map(|c| c.generation).collect();
    let n = if let Some(workspace_id) = workspace_id {
        let n = tx.execute(
            &format!("DELETE FROM {schema}.session_summary_dirty d USING unnest($3::text[], $4::bigint[]) AS expected(session_id, generation) WHERE d.workspace_id = $1 AND d.claim_holder = $2 AND d.session_id = expected.session_id AND d.generation = expected.generation"),
            &[&workspace_id, &claim_token, &ids, &generations],
        ).await.context("ack workspace dirty DELETE")?;
        clear_dirty_claims_in_transaction(tx, schema, Some(workspace_id), &ids, claim_token)
            .await?;
        n
    } else {
        let n = tx.execute(
            &format!("DELETE FROM {schema}.session_summary_dirty d USING unnest($2::text[], $3::bigint[]) AS expected(session_id, generation) WHERE d.claim_holder = $1 AND d.session_id = expected.session_id AND d.generation = expected.generation"),
            &[&claim_token, &ids, &generations],
        ).await.context("ack dirty DELETE")?;
        clear_dirty_claims_in_transaction(tx, schema, None, &ids, claim_token).await?;
        n
    };
    Ok(n)
}

async fn clear_dirty_claims_in_transaction(
    tx: &deadpool_postgres::Transaction<'_>,
    schema: &str,
    workspace_id: Option<&str>,
    session_ids: &[String],
    claim_token: &str,
) -> Result<()> {
    if let Some(workspace_id) = workspace_id {
        tx.execute(
            &format!("UPDATE {schema}.session_summary_dirty SET claim_holder = NULL, claim_until = NULL WHERE workspace_id = $1 AND claim_holder = $2 AND session_id = ANY($3)"),
            &[&workspace_id, &claim_token, &session_ids],
        )
        .await
        .context("clear surviving workspace dirty claims")?;
    } else {
        tx.execute(
            &format!("UPDATE {schema}.session_summary_dirty SET claim_holder = NULL, claim_until = NULL WHERE claim_holder = $1 AND session_id = ANY($2)"),
            &[&claim_token, &session_ids],
        )
        .await
        .context("clear surviving dirty claims")?;
    }
    Ok(())
}

#[allow(dead_code)]
pub async fn upsert_summary_rows(
    pool: &Pool,
    metadata_schema: &str,
    rows: &[SummaryRow],
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let client = pool.get().await.context("upsert summary pool")?;
    upsert_summary_rows_on(&client, metadata_schema, None, rows).await
}

pub async fn upsert_summary_rows_for_workspace(
    pool: &Pool,
    metadata_schema: &str,
    workspace_id: &str,
    rows: &[SummaryRow],
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let client = pool.get().await.context("upsert workspace summary pool")?;
    upsert_summary_rows_on(&client, metadata_schema, Some(workspace_id), rows).await
}

pub(super) async fn upsert_summary_rows_on<C>(
    client: &C,
    metadata_schema: &str,
    workspace_id: Option<&str>,
    rows: &[SummaryRow],
) -> Result<()>
where
    C: deadpool_postgres::GenericClient + Sync,
{
    if rows.is_empty() {
        return Ok(());
    }
    let schema = quote_pg_ident(metadata_schema);
    let sql = match workspace_id {
        Some(_) => {
            crate::sql::session_summary::compile_session_summary_upsert_sql_for_workspace(&schema)
        }
        None => crate::sql::session_summary::compile_session_summary_upsert_sql(&schema),
    };
    let now = Utc::now();
    let session_ids: Vec<String> = rows.iter().map(|row| row.session_id.clone()).collect();
    let start_time_ns: Vec<i64> = rows.iter().map(|row| row.start_time_ns).collect();
    let end_time_ns: Vec<Option<i64>> = rows.iter().map(|row| row.end_time_ns).collect();
    let observation_count: Vec<i64> = rows.iter().map(|row| row.observation_count).collect();
    let error_count: Vec<i64> = rows.iter().map(|row| row.error_count).collect();
    let input_tokens: Vec<Option<i64>> = rows.iter().map(|row| row.input_tokens).collect();
    let output_tokens: Vec<Option<i64>> = rows.iter().map(|row| row.output_tokens).collect();
    let total_tokens: Vec<Option<i64>> = rows.iter().map(|row| row.total_tokens).collect();
    let total_cost: Vec<Option<f64>> = rows.iter().map(|row| row.total_cost).collect();
    let agent_names: Vec<Option<String>> = rows.iter().map(|row| row.agent_name.clone()).collect();
    let user_ids: Vec<Option<String>> = rows.iter().map(|row| row.user_id.clone()).collect();
    let model_names: Vec<Option<String>> = rows.iter().map(|row| row.model_name.clone()).collect();
    let updated_at = vec![now; rows.len()];
    let workspace_id_value = workspace_id.map(str::to_owned);

    let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = Vec::with_capacity(14);
    if let Some(workspace_id) = workspace_id_value.as_ref() {
        params.push(workspace_id as &(dyn tokio_postgres::types::ToSql + Sync));
    }
    params.extend([
        &session_ids as &(dyn tokio_postgres::types::ToSql + Sync),
        &start_time_ns,
        &end_time_ns,
        &observation_count,
        &error_count,
        &input_tokens,
        &output_tokens,
        &total_tokens,
        &total_cost,
        &agent_names,
        &user_ids,
        &model_names,
        &updated_at,
    ]);
    let statement = client
        .prepare_cached(&sql)
        .await
        .context("prepare session_summary UPSERT")?;
    client
        .execute(&statement, &params)
        .await
        .context("session_summary UPSERT")?;
    Ok(())
}

pub(crate) async fn publish_claimed_summary_rows(
    pool: &Pool,
    metadata_schema: &str,
    workspace_id: Option<&str>,
    claims: &[DirtyClaim],
    claim_token: &str,
    rows: &[SummaryRow],
) -> Result<(u64, std::time::Duration, std::time::Duration)> {
    let mut client = pool.get().await.context("publish claimed summary pool")?;
    let tx = client
        .transaction()
        .await
        .context("publish claimed summary transaction")?;
    let schema = quote_pg_ident(metadata_schema);
    let ids: Vec<String> = claims.iter().map(|c| c.session_id.clone()).collect();
    let owned = if let Some(workspace_id) = workspace_id {
        tx.query(
            &format!("SELECT session_id, generation FROM {schema}.session_summary_dirty WHERE workspace_id = $1 AND claim_holder = $2 AND claim_until > clock_timestamp() AND session_id = ANY($3) FOR UPDATE"),
            &[&workspace_id, &claim_token, &ids],
        ).await.context("lock claimed workspace rows")?
    } else {
        tx.query(
            &format!("SELECT session_id, generation FROM {schema}.session_summary_dirty WHERE claim_holder = $1 AND claim_until > clock_timestamp() AND session_id = ANY($2) FOR UPDATE"),
            &[&claim_token, &ids],
        ).await.context("lock claimed rows")?
    };
    let owned_generations: std::collections::HashMap<String, i64> = owned
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let (still_owned_claims, still_owned_rows) =
        filter_still_owned(&owned_generations, claims, rows);
    if still_owned_claims.is_empty() {
        clear_dirty_claims_in_transaction(&tx, &schema, workspace_id, &ids, claim_token).await?;
        tx.commit().await.context("release stale dirty claim")?;
        anyhow::bail!("dirty-row claim expired or was reclaimed before summary publication");
    }

    let upsert_started = std::time::Instant::now();
    upsert_summary_rows_on(&tx, metadata_schema, workspace_id, &still_owned_rows).await?;
    let upsert_elapsed = upsert_started.elapsed();
    let ack_started = std::time::Instant::now();
    let acked =
        ack_dirty_in_transaction(&tx, &schema, workspace_id, &still_owned_claims, claim_token)
            .await?;
    let ack_elapsed = ack_started.elapsed();
    tx.commit()
        .await
        .context("publish claimed summary commit")?;
    Ok((acked, upsert_elapsed, ack_elapsed))
}

fn filter_still_owned(
    owned_generations: &std::collections::HashMap<String, i64>,
    claims: &[DirtyClaim],
    rows: &[SummaryRow],
) -> (Vec<DirtyClaim>, Vec<SummaryRow>) {
    let still_owned_ids: std::collections::HashSet<String> = claims
        .iter()
        .filter(|claim| {
            owned_generations
                .get(&claim.session_id)
                .is_some_and(|generation| *generation == claim.generation)
        })
        .map(|claim| claim.session_id.clone())
        .collect();
    let still_owned_claims: Vec<DirtyClaim> = claims
        .iter()
        .filter(|claim| still_owned_ids.contains(&claim.session_id))
        .cloned()
        .collect();
    let still_owned_rows: Vec<SummaryRow> = rows
        .iter()
        .filter(|row| still_owned_ids.contains(&row.session_id))
        .cloned()
        .collect();
    (still_owned_claims, still_owned_rows)
}

/// Reject inverted or oversized rebuild windows (ops + periodic share this).
pub fn validate_rebuild_window(
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    max_reduce_span_seconds: u64,
) -> Result<(), String> {
    if from > to {
        return Err("`from` must be <= `to`".to_string());
    }
    let span_secs = (to - from).num_seconds();
    if span_secs < 0 {
        return Err("`from` must be <= `to`".to_string());
    }
    if (span_secs as u64) > max_reduce_span_seconds {
        return Err(format!(
            "rebuild window exceeds max_reduce_span_seconds ({max_reduce_span_seconds})"
        ));
    }
    Ok(())
}

/// Window rebuild: lake aggregate (no IN-list) → absolute UPSERT. No dirty claim/ack.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn rebuild_workspace_window(
    pool: &Pool,
    metadata_schema: &str,
    config: &Config,
    scope: &PhysicalScope,
    catalog_pool: std::sync::Arc<crate::storage::ducklake::CatalogPool>,
    workspace_id: &str,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    max_reduce_span_seconds: u64,
) -> Result<usize> {
    rebuild_workspace_window_cancellable(
        pool,
        metadata_schema,
        config,
        scope,
        catalog_pool,
        workspace_id,
        from,
        to,
        max_reduce_span_seconds,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn rebuild_workspace_window_cancellable(
    pool: &Pool,
    metadata_schema: &str,
    config: &Config,
    scope: &PhysicalScope,
    catalog_pool: std::sync::Arc<crate::storage::ducklake::CatalogPool>,
    workspace_id: &str,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    max_reduce_span_seconds: u64,
    cancel_token: Option<crate::storage::ducklake::QueryCancelToken>,
) -> Result<usize> {
    validate_rebuild_window(from, to, max_reduce_span_seconds).map_err(|msg| anyhow!(msg))?;
    let workspace_scoped =
        config.ducklake.workspace_scope_mode == crate::workspace_scope::WorkspaceScopeMode::Shared;
    let config = config.clone();
    let scope = scope.clone();
    let workspace_id_for_lake = workspace_id.to_string();
    let rows = tokio::task::spawn_blocking(move || {
        let workspace_filter = workspace_scoped.then_some(workspace_id_for_lake.as_str());
        crate::compaction::session_summary_access::aggregate_sessions_from_lake_pooled_cancellable(
            &catalog_pool,
            &config,
            &scope,
            None,
            workspace_filter,
            from,
            to,
            cancel_token.as_ref(),
        )
    })
    .await
    .map_err(|e| anyhow!("rebuild join: {e}"))??;
    if workspace_scoped {
        upsert_summary_rows_for_workspace(pool, metadata_schema, workspace_id, &rows).await?;
    } else {
        upsert_summary_rows(pool, metadata_schema, &rows).await?;
    }
    Ok(rows.len())
}

/// Full reduce pipeline for one workspace. Empty dirty → Ok no-op.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn reduce_workspace(
    pool: &Pool,
    metadata_schema: &str,
    workspace_id: &str,
    config: &Config,
    scope: &PhysicalScope,
    catalog_pool: std::sync::Arc<crate::storage::ducklake::CatalogPool>,
    max_sessions: u64,
) -> Result<usize> {
    let reduce_started = std::time::Instant::now();
    let workspace_scoped =
        config.ducklake.workspace_scope_mode == crate::workspace_scope::WorkspaceScopeMode::Shared;
    let depth = match if workspace_scoped {
        dirty_depth_for_workspace(pool, metadata_schema, workspace_id).await
    } else {
        dirty_depth(pool, metadata_schema).await
    } {
        Ok(n) => n,
        Err(err) => {
            warn!(
                tenant = %workspace_id,
                error = %err,
                "session_summary dirty_depth query failed"
            );
            0
        }
    };
    crate::self_monitoring::set_session_summary_dirty_depth(workspace_id, depth.max(0) as u64);

    let claim_started = std::time::Instant::now();
    let claim_ttl =
        std::time::Duration::from_secs(config.session_summary.dirty_claim_ttl_seconds.max(1));
    let (claims, _snapshot) = if workspace_scoped {
        claim_dirty_for_workspace(pool, metadata_schema, workspace_id, max_sessions, claim_ttl)
            .await?
    } else {
        claim_dirty(pool, metadata_schema, max_sessions, claim_ttl).await?
    };
    crate::self_monitoring::record_session_summary_reduce_step(
        workspace_id,
        crate::self_monitoring::reduce_step::CLAIM,
        claim_started.elapsed(),
    );
    if claims.is_empty() {
        crate::self_monitoring::record_session_summary_reduce_step(
            workspace_id,
            crate::self_monitoring::reduce_step::TOTAL,
            reduce_started.elapsed(),
        );
        return Ok(0);
    }

    let ids: Vec<String> = claims.iter().map(|c| c.session_id.clone()).collect();
    let bounds: std::collections::HashMap<String, (i64, Option<i64>)> = if workspace_scoped {
        load_summary_bounds_for_workspace(pool, metadata_schema, workspace_id, &ids).await?
    } else {
        load_summary_bounds(pool, metadata_schema, &ids).await?
    };
    let now = Utc::now();
    let (from, to) =
        batch_reduce_window(&claims, &bounds).ok_or_else(|| anyhow!("empty claims after claim"))?;

    let lag_secs = claims
        .iter()
        .map(|c| (now - c.updated_at).num_seconds().max(0) as u64)
        .max()
        .unwrap_or(0);
    crate::self_monitoring::record_session_summary_reducer_lag(workspace_id, lag_secs);

    let config = config.clone();
    let scope = scope.clone();
    let ids_for_lake = ids.clone();
    let tenant_id_for_lake = workspace_id.to_string();
    let aggregate_started = std::time::Instant::now();
    let rows = tokio::task::spawn_blocking(move || {
        let workspace_filter = workspace_scoped.then_some(tenant_id_for_lake.as_str());
        crate::compaction::session_summary_access::aggregate_sessions_from_lake_pooled(
            &catalog_pool,
            &config,
            &scope,
            Some(&ids_for_lake),
            workspace_filter,
            from,
            to,
        )
    })
    .await
    .map_err(|e| anyhow!("reduce join: {e}"))??;
    crate::self_monitoring::record_session_summary_reduce_step(
        workspace_id,
        crate::self_monitoring::reduce_step::AGGREGATE,
        aggregate_started.elapsed(),
    );

    let claim_token = &claims[0].claim_token;
    let (acked, upsert_elapsed, ack_elapsed) = publish_claimed_summary_rows(
        pool,
        metadata_schema,
        workspace_scoped.then_some(workspace_id),
        &claims,
        claim_token,
        &rows,
    )
    .await?;
    crate::self_monitoring::record_session_summary_reduce_step(
        workspace_id,
        crate::self_monitoring::reduce_step::UPSERT,
        upsert_elapsed,
    );
    crate::self_monitoring::record_session_summary_reduce_step(
        workspace_id,
        crate::self_monitoring::reduce_step::ACK,
        ack_elapsed,
    );
    if acked < ids.len() as u64 {
        warn!(
            tenant = %workspace_id,
            claimed = ids.len(),
            acked,
            "session_summary ack deleted fewer rows than claimed (concurrent dirty likely)"
        );
    }
    crate::self_monitoring::record_session_summary_sessions_reduced(
        workspace_id,
        rows.len() as u64,
    );
    crate::self_monitoring::record_session_summary_reduce_step(
        workspace_id,
        crate::self_monitoring::reduce_step::TOTAL,
        reduce_started.elapsed(),
    );
    Ok(rows.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn dirty_reduction_uses_the_full_historical_session_window() {
        let dirty_min = Utc.with_ymd_and_hms(2024, 1, 10, 0, 0, 0).unwrap();
        let dirty_max = Utc.with_ymd_and_hms(2024, 1, 10, 12, 0, 0).unwrap();
        let summary_start = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap();
        let summary_end = Utc.with_ymd_and_hms(2024, 1, 20, 0, 0, 0).unwrap();
        let (from, to) =
            compute_reduce_bounds(dirty_min, dirty_max, Some(summary_start), Some(summary_end));
        assert_eq!(from, summary_start);
        assert_eq!(to, summary_end);

        let old_claim = Utc.with_ymd_and_hms(2020, 1, 1, 0, 0, 0).unwrap();
        let (from_old, to_old) = compute_reduce_bounds(old_claim, dirty_max, None, None);
        assert_eq!(from_old, old_claim);
        assert_eq!(to_old, dirty_max);
    }

    #[test]
    fn batch_window_unions_sessions() {
        let claims = vec![
            DirtyClaim {
                session_id: "a".into(),
                min_ts_ns: crate::models::event_time::to_ns(
                    Utc.with_ymd_and_hms(2024, 1, 5, 0, 0, 0).unwrap(),
                ),
                max_ts_ns: crate::models::event_time::to_ns(
                    Utc.with_ymd_and_hms(2024, 1, 5, 1, 0, 0).unwrap(),
                ),
                updated_at: Utc::now(),
                generation: 1,
                claim_token: "test".into(),
            },
            DirtyClaim {
                session_id: "b".into(),
                min_ts_ns: crate::models::event_time::to_ns(
                    Utc.with_ymd_and_hms(2024, 1, 8, 0, 0, 0).unwrap(),
                ),
                max_ts_ns: crate::models::event_time::to_ns(
                    Utc.with_ymd_and_hms(2024, 1, 8, 2, 0, 0).unwrap(),
                ),
                updated_at: Utc::now(),
                generation: 1,
                claim_token: "test".into(),
            },
        ];
        let (from, to) = batch_reduce_window(&claims, &Default::default()).unwrap();
        assert_eq!(
            from,
            crate::models::event_time::from_ns(claims[0].min_ts_ns)
        );
        assert_eq!(to, crate::models::event_time::from_ns(claims[1].max_ts_ns));
    }

    #[test]
    fn rebuild_window_rejects_inverted_and_oversized() {
        let from = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap();
        let to = Utc.with_ymd_and_hms(2024, 1, 2, 0, 0, 0).unwrap();
        assert!(validate_rebuild_window(from, to, 86400).is_ok());
        assert!(validate_rebuild_window(to, from, 86400).is_err());
        assert!(validate_rebuild_window(from, to, 3600).is_err());
    }

    #[test]
    fn prepare_reduce_duckdb_installs_gcs_secret_for_gs_data_path() {
        let prev_id = std::env::var("GCS_HMAC_ACCESS_KEY_ID").ok();
        let prev_secret = std::env::var("GCS_HMAC_SECRET").ok();
        std::env::set_var("GCS_HMAC_ACCESS_KEY_ID", "reduce-test-key");
        std::env::set_var("GCS_HMAC_SECRET", "reduce-test-secret");

        let mut config = Config::default();
        config.ducklake.data_path = "gs://softprobe-test/ducklake/".to_string();
        let scope = PhysicalScope::from_ducklake(&config.ducklake);
        let result = crate::compaction::session_summary_access::prepare_session_summary_duckdb(
            &config, &scope,
        );

        match prev_id {
            Some(v) => std::env::set_var("GCS_HMAC_ACCESS_KEY_ID", v),
            None => std::env::remove_var("GCS_HMAC_ACCESS_KEY_ID"),
        }
        match prev_secret {
            Some(v) => std::env::set_var("GCS_HMAC_SECRET", v),
            None => std::env::remove_var("GCS_HMAC_SECRET"),
        }

        let conn = result.expect("prepare_reduce_duckdb");
        let n: i64 = conn
            .query_row(
                "SELECT count(*) FROM duckdb_secrets() WHERE name = 'gcs_hmac'",
                [],
                |row| row.get(0),
            )
            .expect("duckdb_secrets");
        assert_eq!(
            n, 1,
            "reduce/rebuild must install GCS secret before scanning Parquet"
        );
    }

    #[test]
    fn filter_still_owned_drops_bumped_generation_and_expired_claims() {
        let now = Utc::now();
        let claims = vec![
            DirtyClaim {
                session_id: "s-unchanged".into(),
                min_ts_ns: 1,
                max_ts_ns: 2,
                updated_at: now,
                generation: 1,
                claim_token: "tok".into(),
            },
            DirtyClaim {
                session_id: "s-redirtied".into(),
                min_ts_ns: 1,
                max_ts_ns: 2,
                updated_at: now,
                generation: 1,
                claim_token: "tok".into(),
            },
            DirtyClaim {
                session_id: "s-stolen".into(),
                min_ts_ns: 1,
                max_ts_ns: 2,
                updated_at: now,
                generation: 1,
                claim_token: "tok".into(),
            },
        ];
        let rows: Vec<SummaryRow> = claims
            .iter()
            .map(|c| SummaryRow {
                session_id: c.session_id.clone(),
                start_time_ns: 1,
                end_time_ns: Some(2),
                observation_count: 1,
                error_count: 0,
                input_tokens: None,
                output_tokens: None,
                total_tokens: None,
                total_cost: None,
                agent_name: None,
                user_id: None,
                model_name: None,
            })
            .collect();
        let mut owned = std::collections::HashMap::new();
        owned.insert("s-unchanged".to_string(), 1);
        owned.insert("s-redirtied".to_string(), 2);

        let (kept_claims, kept_rows) = filter_still_owned(&owned, &claims, &rows);
        assert_eq!(
            kept_claims
                .iter()
                .map(|c| c.session_id.as_str())
                .collect::<Vec<_>>(),
            vec!["s-unchanged"]
        );
        assert_eq!(
            kept_rows
                .iter()
                .map(|r| r.session_id.as_str())
                .collect::<Vec<_>>(),
            vec!["s-unchanged"]
        );
    }
}
