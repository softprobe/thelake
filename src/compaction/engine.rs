//! Physical-scope maintenance facade.

use crate::catalog_sessions::CatalogSessions;
use crate::config::Config;
use crate::storage::ducklake::PhysicalScope;
use crate::workspace::DuckLakeScopeResolver;
use crate::workspace_scope::DEFAULT_WORKSPACE_ID;
use anyhow::{anyhow, Result};
use chrono::Utc;
use duckdb::Connection;
use tokio::sync::watch;

fn ensure_maintenance_lease_active(lease_lost: &watch::Receiver<bool>) -> Result<()> {
    if *lease_lost.borrow() {
        anyhow::bail!("maintenance lease lost")
    }
    Ok(())
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl AbortOnDrop {
    fn abort(&self) {
        self.0.abort();
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Full ordered maintenance table list (traces / logs / scores).
pub fn maintenance_table_names() -> Vec<&'static str> {
    vec!["traces", "logs", "scores"]
}

#[derive(Clone)]
/// Physical-scope maintenance facade.
///
/// This is the only production owner of DuckDB connections used for
/// compaction, metadata cleanup, and session-summary reduction.
pub struct MaintenanceEngine {
    config: Config,
    default_physical: PhysicalScope,
    scope_registry: DuckLakeScopeResolver,
    sessions: CatalogSessions,
}

/// Opaque physical scope selected by `MaintenanceEngine`.
#[derive(Clone)]
pub(crate) struct MaintenanceScope {
    scope_key: String,
    physical: PhysicalScope,
}

impl MaintenanceEngine {
    pub(crate) fn new(
        config: &Config,
        scope_registry: DuckLakeScopeResolver,
        sessions: CatalogSessions,
    ) -> Self {
        Self {
            config: config.clone(),
            default_physical: scope_registry.default_physical_scope().clone(),
            scope_registry,
            sessions,
        }
    }

    async fn with_maintenance_conn<R: Send + 'static>(
        &self,
        physical: &PhysicalScope,
        f: impl FnOnce(&Connection) -> Result<R> + Send + 'static,
    ) -> Result<(R, bool, std::time::Duration)> {
        self.sessions
            .pool_for(physical)
            .await?
            .with_maintenance(f)
            .await
    }

    /// Validate every physical scope before the service reports readiness.
    pub(crate) async fn validate_startup(&self) -> Result<()> {
        for (scope_key, physical) in self.physical_scopes().await? {
            self.with_maintenance_conn(&physical, validate_newer_than_extension)
                .await
                .map_err(|error| anyhow!("maintenance open failed for {scope_key}: {error}"))?;
        }
        Ok(())
    }

    pub async fn run_once(&self) -> Result<()> {
        self.run_pass().await
    }

    /// Purge one workspace from the shared catalog under the same distributed
    /// lease used by scheduled maintenance. The durable binding tombstone is
    /// installed by WorkspaceManager before this method is called.
    pub(crate) async fn purge_shared_workspace(&self, workspace_id: &str) -> Result<()> {
        if self.config.ducklake.workspace_scope_mode
            != crate::workspace_scope::WorkspaceScopeMode::Shared
        {
            anyhow::bail!("workspace purge requires shared workspace scope mode");
        }
        if self.scope_registry.is_sqlite() {
            anyhow::bail!("shared workspace purge requires PostgreSQL catalog registry");
        }

        let physical = self.default_physical.clone();
        let scope_key = physical.id().registry_token().to_string();
        let holder_id = format!("workspace-purge-{}", uuid::Uuid::new_v4());
        let lease_ttl =
            std::time::Duration::from_secs(self.config.async_jobs.lease_ttl_seconds.max(1));
        let leases = self.scope_registry.metadata().lease_store();
        let token = loop {
            if let Some(token) = leases
                .acquire_lease(
                    crate::compaction::PHYSICAL_SCOPE_MAINTENANCE_JOB,
                    &scope_key,
                    &holder_id,
                    lease_ttl,
                )
                .await?
            {
                break token;
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        };

        let (lost_tx, lost_rx) = watch::channel(false);
        let heartbeat_every =
            std::time::Duration::from_secs(self.config.async_jobs.heartbeat_seconds.max(1));
        let heartbeat_leases = leases.clone();
        let heartbeat_job = crate::compaction::PHYSICAL_SCOPE_MAINTENANCE_JOB.to_string();
        let heartbeat_scope = scope_key.clone();
        let heartbeat_token = token.clone();
        let heartbeat = AbortOnDrop(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(heartbeat_every);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if heartbeat_leases
                    .heartbeat_lease(
                        &heartbeat_job,
                        &heartbeat_scope,
                        &heartbeat_token,
                        lease_ttl,
                    )
                    .await
                    .is_err()
                {
                    let _ = lost_tx.send(true);
                    break;
                }
            }
        }));

        let result = self
            .purge_shared_workspace_under_lease(
                workspace_id,
                &scope_key,
                &physical,
                &token,
                lost_rx,
            )
            .await;
        heartbeat.abort();
        let release = leases
            .release_lease(
                crate::compaction::PHYSICAL_SCOPE_MAINTENANCE_JOB,
                &scope_key,
                &token,
            )
            .await;
        result?;
        release?;
        Ok(())
    }

    async fn purge_shared_workspace_under_lease(
        &self,
        workspace_id: &str,
        scope_key: &str,
        physical: &PhysicalScope,
        token: &crate::async_jobs::LeaseToken,
        lease_lost: watch::Receiver<bool>,
    ) -> Result<()> {
        ensure_maintenance_lease_active(&lease_lost)?;
        let upsert_sql =
            crate::sql::maintenance::scope_config_upsert_sql(self.scope_registry.registry_schema());
        let registry_schema = self.scope_registry.registry_schema().to_owned();
        let scope_key_owned = scope_key.to_owned();
        let workspace_id_owned = workspace_id.to_owned();
        let physical_owned = physical.clone();
        let holder_id_owned = token.holder_id.clone();
        let lease_epoch = token.epoch;
        let maint_enabled = self.config.maintenance.enabled;
        let meta_enabled = self.config.maintenance.metadata_enabled;
        let grace_secs = self.config.maintenance.reader_safety_grace_seconds as i64;
        let script_lease_lost = lease_lost.clone();
        let ((), cold, open_elapsed) = self
            .with_maintenance_conn(physical, move |conn| {
                conn.execute(
                    &upsert_sql,
                    duckdb::params![
                        scope_key_owned.as_str(),
                        physical_owned.attach_alias(),
                        physical_owned.pg_namespace(),
                        maint_enabled,
                        meta_enabled,
                        grace_secs,
                        Some(crate::compaction::PHYSICAL_SCOPE_MAINTENANCE_JOB),
                        Some(holder_id_owned.as_str()),
                        lease_epoch,
                    ],
                )?;
                let statements =
                    crate::storage::ducklake::workspace_views::workspace_purge_statements(
                        conn,
                        &physical_owned,
                        &workspace_id_owned,
                        &registry_schema,
                        &scope_key_owned,
                        &holder_id_owned,
                        lease_epoch,
                    )?;
                for sql in statements {
                    ensure_maintenance_lease_active(&script_lease_lost)?;
                    execute_maintenance_script(conn, &sql, Some(&script_lease_lost))?;
                }
                Ok(())
            })
            .await?;
        crate::self_monitoring::record_maintenance_step(
            scope_key,
            if cold {
                crate::self_monitoring::maintenance_step::OPEN_ATTACH
            } else {
                crate::self_monitoring::maintenance_step::OPEN_ATTACH_WARM
            },
            None,
            open_elapsed,
        );

        // A workspace's delete snapshot is retired only after the same reader
        // grace used by normal maintenance has elapsed. Expiring that snapshot
        // schedules its old files for deletion, and DuckLake applies the same
        // grace to those scheduled entries. Keep the distributed lease
        // heartbeating through both waits so the final pass can remove the
        // files before the durable workspace tombstone is completed. The
        // passes also force catalog snapshot/file cleanup when periodic
        // metadata maintenance is disabled; shared snapshot history is
        // catalog-wide.
        let grace =
            std::time::Duration::from_secs(self.config.maintenance.reader_safety_grace_seconds);
        wait_for_workspace_reader_safety_grace(grace).await;

        let mut ensure_active = || ensure_maintenance_lease_active(&lease_lost);
        self.run_physical_scope_pass_with_fence(
            scope_key,
            physical,
            Some(token),
            Some(lease_lost.clone()),
            true,
            &mut ensure_active,
        )
        .await?;

        // Snapshot expiration above can enqueue files only at the end of its
        // maintenance pass. Give readers that began before expiration the
        // configured grace window, then run maintenance again so cleanup_old_files
        // can safely remove those newly scheduled files before deletion is
        // acknowledged as complete. If the worker stops during this wait, its
        // durable tombstone makes the next attempt repeat this idempotently.
        wait_for_workspace_reader_safety_grace(grace).await;
        ensure_active()?;
        self.run_physical_scope_pass_with_fence(
            scope_key,
            physical,
            Some(token),
            Some(lease_lost.clone()),
            true,
            &mut ensure_active,
        )
        .await
    }

    /// Run the SQL maintenance script for each physical scope.
    pub async fn run_pass(&self) -> Result<()> {
        crate::self_monitoring::record_maintenance();
        let mut ensure_active = || Ok(());
        for (scope_key, physical) in self.physical_scopes().await? {
            self.run_physical_scope_pass_with_fence(
                &scope_key,
                &physical,
                None,
                None,
                false,
                &mut ensure_active,
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn resolve_scope(&self, scope_key: &str) -> Result<MaintenanceScope> {
        let scope_key = crate::workspace_scope::effective_workspace_id(scope_key).to_string();
        // `_default` names the configured physical scope when no workspace
        // binding points at it yet.
        let physical = if scope_key == DEFAULT_WORKSPACE_ID {
            self.default_physical.clone()
        } else {
            self.scope_registry
                .resolve_scope_without_tables(&scope_key)
                .await
                .map_err(|_| anyhow!("unknown maintenance scope {scope_key}"))?
        };
        self.sessions.bind_workspace(&scope_key, &physical);
        Ok(MaintenanceScope {
            scope_key,
            physical,
        })
    }

    pub async fn reduce_session_summary_for_key(
        &self,
        scope_key: &str,
        max_sessions: u64,
    ) -> Result<usize> {
        let scope = self.resolve_scope(scope_key).await?;
        self.reduce_session_summary(&scope, max_sessions).await
    }

    pub async fn rebuild_session_summary_for_key(
        &self,
        scope_key: &str,
        from: chrono::DateTime<Utc>,
        to: chrono::DateTime<Utc>,
        max_reduce_span_seconds: u64,
    ) -> Result<usize> {
        let scope = self.resolve_scope(scope_key).await?;
        self.rebuild_session_summary(&scope, from, to, max_reduce_span_seconds)
            .await
    }

    pub(crate) async fn rebuild_session_summary_for_key_cancellable(
        &self,
        scope_key: &str,
        from: chrono::DateTime<Utc>,
        to: chrono::DateTime<Utc>,
        max_reduce_span_seconds: u64,
        cancel_token: crate::storage::ducklake::QueryCancelToken,
    ) -> Result<usize> {
        let scope = self.resolve_scope(scope_key).await?;
        crate::session_summary::rebuild_workspace_window_cancellable(
            self.scope_registry.metadata(),
            scope.physical.pg_namespace(),
            &self.config,
            &scope.physical,
            self.sessions.pool_for(&scope.physical).await?,
            &scope.scope_key,
            from,
            to,
            max_reduce_span_seconds,
            Some(cancel_token),
        )
        .await
    }

    pub(crate) async fn reduce_session_summary(
        &self,
        scope: &MaintenanceScope,
        max_sessions: u64,
    ) -> Result<usize> {
        crate::session_summary::reduce_workspace(
            self.scope_registry.metadata(),
            scope.physical.pg_namespace(),
            &scope.scope_key,
            &self.config,
            &scope.physical,
            &self.sessions,
            max_sessions,
        )
        .await
    }

    pub(crate) async fn rebuild_session_summary(
        &self,
        scope: &MaintenanceScope,
        from: chrono::DateTime<Utc>,
        to: chrono::DateTime<Utc>,
        max_reduce_span_seconds: u64,
    ) -> Result<usize> {
        crate::session_summary::rebuild_workspace_window(
            self.scope_registry.metadata(),
            scope.physical.pg_namespace(),
            &self.config,
            &scope.physical,
            self.sessions.pool_for(&scope.physical).await?,
            &scope.scope_key,
            from,
            to,
            max_reduce_span_seconds,
        )
        .await
    }

    pub(crate) async fn workspace_scopes(&self) -> Result<Vec<(String, PhysicalScope)>> {
        let mut scopes = Vec::new();
        let default = self.default_physical.clone();
        let mut saw_default = false;
        for (scope_id, scope) in self.scope_registry.list_scopes().await? {
            if scope.same_warehouse_as(&default) {
                saw_default = true;
            }
            self.sessions.bind_workspace(&scope_id, &scope);
            scopes.push((scope_id, scope));
        }
        if !saw_default {
            self.sessions.bind_workspace(DEFAULT_WORKSPACE_ID, &default);
            scopes.insert(0, (DEFAULT_WORKSPACE_ID.to_string(), default));
        }
        Ok(scopes)
    }

    /// Workspace ids for per-tenant jobs (session_summary). Not warehouse-deduped.
    pub async fn workspace_scope_keys(&self) -> Result<Vec<String>> {
        let keys: Vec<String> = self
            .workspace_scopes()
            .await?
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        Ok(keys)
    }

    pub(crate) async fn physical_scopes(&self) -> Result<Vec<(String, PhysicalScope)>> {
        Ok(deduplicate_physical_scopes(self.workspace_scopes().await?))
    }

    /// Deduped physical-scope keys for lake maintenance (one pass per warehouse).
    pub async fn maintenance_scope_keys(&self) -> Result<Vec<String>> {
        Ok(self
            .physical_scopes()
            .await?
            .into_iter()
            .map(|(id, _)| id)
            .collect())
    }

    async fn lookup_physical_scope(&self, scope_key: &str) -> Result<PhysicalScope> {
        physical_scope_for_key(self.physical_scopes().await?, scope_key)
    }

    /// Resolve by maintenance key, then run one SQL maintenance pass.
    pub async fn run_pass_for_key(&self, scope_key: &str) -> Result<()> {
        let physical = self.lookup_physical_scope(scope_key).await?;
        let mut ensure_active = || Ok(());
        self.run_physical_scope_pass_with_fence(
            scope_key,
            &physical,
            None,
            None,
            false,
            &mut ensure_active,
        )
        .await
    }

    pub(crate) async fn run_pass_for_key_fenced(
        &self,
        scope_key: &str,
        lease_token: &crate::async_jobs::LeaseToken,
        lease_lost: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut ensure_active = || ensure_maintenance_lease_active(&lease_lost);
        let script_lease_lost = lease_lost.clone();
        ensure_active()?;
        let physical = self.lookup_physical_scope(scope_key).await?;
        ensure_active()?;
        self.run_physical_scope_pass_with_fence(
            scope_key,
            &physical,
            Some(lease_token),
            Some(script_lease_lost),
            false,
            &mut ensure_active,
        )
        .await
    }

    /// One SQL maintenance script for a physical scope.
    async fn run_physical_scope_pass_with_fence(
        &self,
        scope_key: &str,
        physical: &PhysicalScope,
        lease_token: Option<&crate::async_jobs::LeaseToken>,
        lease_lost: Option<watch::Receiver<bool>>,
        force_metadata_cleanup: bool,
        ensure_active: &mut (dyn FnMut() -> Result<()> + Send),
    ) -> Result<()> {
        let started = std::time::Instant::now();
        ensure_active()?;
        let is_sqlite = self.scope_registry.is_sqlite();
        let lease_epoch = lease_token.map(|token| token.epoch).unwrap_or(0);
        let sql = if is_sqlite {
            crate::sql::maintenance::render_local_maintenance_sql(
                &crate::sql::maintenance::MaintenanceLocalSqlParams {
                    catalog_alias: physical.attach_alias(),
                    metadata_schema: physical.pg_namespace(),
                    compaction_enabled: self.config.maintenance.enabled,
                    metadata_enabled: self.config.maintenance.metadata_enabled
                        || force_metadata_cleanup,
                    reader_safety_grace_seconds: self
                        .config
                        .maintenance
                        .reader_safety_grace_seconds,
                },
            )
        } else {
            crate::sql::maintenance::render_maintenance_sql(
                &crate::sql::maintenance::MaintenanceSqlParams {
                    registry_schema: self.scope_registry.registry_schema(),
                    scope_key,
                    lease_epoch,
                },
            )
        };
        let upsert_sql =
            crate::sql::maintenance::scope_config_upsert_sql(self.scope_registry.registry_schema());
        let scope_key_owned = scope_key.to_owned();
        let attach_alias = physical.attach_alias().to_owned();
        let pg_namespace = physical.pg_namespace().to_owned();
        let maint_enabled = self.config.maintenance.enabled;
        let meta_enabled = self.config.maintenance.metadata_enabled || force_metadata_cleanup;
        let grace_secs = self.config.maintenance.reader_safety_grace_seconds as i64;
        let maint_config = self.config.maintenance.clone();
        let registry_schema_owned = self.scope_registry.registry_schema().to_owned();
        let lease_job = lease_token.map(|_| crate::compaction::PHYSICAL_SCOPE_MAINTENANCE_JOB);
        let lease_holder = lease_token.map(|token| token.holder_id.clone());
        let script_lease_lost = lease_lost;
        let ttl_now = Utc::now();
        let ((), cold, open_elapsed) = self
            .with_maintenance_conn(physical, move |conn| {
                if !is_sqlite {
                    conn.execute(
                        &upsert_sql,
                        duckdb::params![
                            scope_key_owned.as_str(),
                            attach_alias.as_str(),
                            pg_namespace.as_str(),
                            maint_enabled,
                            meta_enabled,
                            grace_secs,
                            lease_job,
                            lease_holder.as_deref(),
                            lease_epoch,
                        ],
                    )?;
                    // Spec B §6.1: run replay-aware daily partition row-level TTL strictly
                    // BEFORE maintenance.sql's ducklake_expire_snapshots + ducklake_cleanup_old_files.
                    if maint_config.daily_partition_ttl_enabled {
                        let ttl_scripts = build_daily_partition_ttl_scripts_for_conn(
                            conn,
                            &maint_config,
                            &registry_schema_owned,
                            &scope_key_owned,
                            &attach_alias,
                            &pg_namespace,
                            lease_holder.as_deref(),
                            lease_epoch,
                            ttl_now,
                        )?;
                        for ttl_sql in ttl_scripts {
                            execute_maintenance_script(conn, &ttl_sql, script_lease_lost.as_ref())?;
                        }
                    }
                }
                execute_maintenance_script(conn, &sql, script_lease_lost.as_ref())?;
                Ok(())
            })
            .await?;
        crate::self_monitoring::record_maintenance_step(
            scope_key,
            if cold {
                crate::self_monitoring::maintenance_step::OPEN_ATTACH
            } else {
                crate::self_monitoring::maintenance_step::OPEN_ATTACH_WARM
            },
            None,
            open_elapsed,
        );
        ensure_active()?;
        crate::self_monitoring::record_maintenance_step(
            scope_key,
            crate::self_monitoring::maintenance_step::PASS_TOTAL,
            None,
            started.elapsed(),
        );
        Ok(())
    }
}

async fn wait_for_workspace_reader_safety_grace(grace: std::time::Duration) {
    if !grace.is_zero() {
        tokio::time::sleep(grace + std::time::Duration::from_secs(1)).await;
    }
}

fn execute_maintenance_script(
    conn: &Connection,
    sql: &str,
    lease_lost: Option<&watch::Receiver<bool>>,
) -> Result<()> {
    let Some(lease_lost) = lease_lost else {
        return crate::sql::execute_maintenance_script(conn, sql);
    };

    let interrupt = conn.interrupt_handle();
    let (finished_tx, finished_rx) = std::sync::mpsc::channel();
    let lease_lost = lease_lost.clone();
    let watcher_lease_lost = lease_lost.clone();
    let watcher = std::thread::spawn(move || loop {
        if *watcher_lease_lost.borrow() || watcher_lease_lost.has_changed().is_err() {
            interrupt.interrupt();
            break;
        }
        match finished_rx.recv_timeout(std::time::Duration::from_millis(25)) {
            Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
        }
    });

    let result = crate::sql::execute_maintenance_script(conn, sql);
    let _ = finished_tx.send(());
    let _ = watcher.join();
    if *lease_lost.borrow() {
        anyhow::bail!("maintenance lease lost");
    }
    result
}

fn quote_duckdb_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

#[allow(clippy::too_many_arguments)]
fn build_daily_partition_ttl_scripts_for_conn(
    conn: &Connection,
    config: &crate::config::MaintenanceConfig,
    registry_schema: &str,
    scope_key: &str,
    attach_alias: &str,
    pg_namespace: &str,
    lease_holder: Option<&str>,
    lease_epoch: i64,
    now: chrono::DateTime<Utc>,
) -> Result<Vec<String>> {
    if !config.daily_partition_ttl_enabled {
        return Ok(Vec::new());
    }
    let metadata_sql = crate::sql::maintenance::table_ttl_metadata_sql();
    let mut table_states = Vec::new();
    for table in maintenance_table_names() {
        let (exists, has_mocker_cols): (bool, bool) = conn.query_row(
            metadata_sql,
            duckdb::params![
                attach_alias,
                pg_namespace,
                table,
                attach_alias,
                pg_namespace,
                table
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if exists {
            table_states.push((table, has_mocker_cols));
        }
    }
    build_daily_partition_ttl_scripts(
        config,
        registry_schema,
        scope_key,
        attach_alias,
        pg_namespace,
        lease_holder,
        lease_epoch,
        now,
        &table_states,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_daily_partition_ttl_scripts(
    config: &crate::config::MaintenanceConfig,
    registry_schema: &str,
    scope_key: &str,
    attach_alias: &str,
    pg_namespace: &str,
    lease_holder: Option<&str>,
    lease_epoch: i64,
    now: chrono::DateTime<Utc>,
    existing_tables: &[(&str, bool)],
) -> Result<Vec<String>> {
    if !config.daily_partition_ttl_enabled {
        return Ok(Vec::new());
    }
    if config.daily_partition_ttl_days == 0 {
        anyhow::bail!(
            "daily_partition_ttl_days must be >= 1 when daily_partition_ttl_enabled is true"
        );
    }
    let days = i64::try_from(config.daily_partition_ttl_days)
        .map_err(|_| anyhow!("daily_partition_ttl_days overflows i64"))?;
    let cutoff = now - chrono::Duration::days(days);
    let replay_retention = config.rolling_case_index_table.as_deref().map(|rolling| {
        crate::sql::maintenance::ReplayRetentionSources {
            rolling_case_index_table: rolling,
            pinned_mocker_table: config.pinned_mocker_table.as_deref(),
            active_replay_traces_table: config.active_replay_traces_table.as_deref(),
        }
    });
    let fence = Some(crate::sql::maintenance::DailyPartitionTtlFence {
        registry_schema,
        scope_key,
        holder_id: lease_holder,
        lease_epoch,
    });

    let mut scripts = Vec::with_capacity(existing_tables.len());
    for &(table, has_mocker_columns) in existing_tables {
        let physical_table = format!(
            "{}.{}.{}",
            quote_duckdb_ident(attach_alias),
            quote_duckdb_ident(pg_namespace),
            quote_duckdb_ident(table),
        );
        let sql = crate::sql::maintenance::render_daily_partition_ttl_sql(
            &crate::sql::maintenance::DailyPartitionTtlParams {
                physical_table: &physical_table,
                catalog: attach_alias,
                schema: pg_namespace,
                table,
                cutoff,
                now,
                has_mocker_columns,
                require_replay_reconciliation: true,
                replay_retention,
                fence,
                rewrite_data_files: true,
            },
        )
        .map_err(|e| anyhow!("render daily partition TTL SQL for {table}: {e}"))?;
        scripts.push(sql);
    }
    Ok(scripts)
}

fn validate_newer_than_extension(conn: &Connection) -> Result<()> {
    let supports_newer_than: bool = conn.query_row(
        crate::sql::maintenance::newer_than_capability_sql(),
        [],
        |row| row.get(0),
    )?;
    if !supports_newer_than {
        anyhow::bail!("loaded DuckLake extension lacks ducklake_merge_adjacent_files(newer_than)");
    }
    Ok(())
}

pub(crate) fn deduplicate_physical_scopes(
    workspace_scopes: Vec<(String, PhysicalScope)>,
) -> Vec<(String, PhysicalScope)> {
    let mut seen = std::collections::HashSet::new();
    let mut physical = Vec::new();
    for (_workspace_id, scope) in workspace_scopes {
        let key = scope.id().registry_token().to_string();
        if seen.insert(key.clone()) {
            physical.push((key, scope));
        }
    }
    physical
}

fn physical_scope_for_key(
    scopes: Vec<(String, PhysicalScope)>,
    scope_key: &str,
) -> Result<PhysicalScope> {
    scopes
        .into_iter()
        .find_map(|(key, scope)| (key == scope_key).then_some(scope))
        .ok_or_else(|| anyhow!("unknown maintenance scope"))
}

#[cfg(test)]
mod tests {
    use super::{physical_scope_for_key, wait_for_workspace_reader_safety_grace};
    use crate::config::Config;
    use crate::workspace::physical_scope_from_config;
    use std::time::Duration;

    #[tokio::test]
    async fn workspace_purge_retries_wait_for_reader_safety_grace() {
        let grace = Duration::from_millis(25);
        let started = std::time::Instant::now();
        wait_for_workspace_reader_safety_grace(grace).await;
        assert!(started.elapsed() >= grace);
    }

    #[test]
    fn maintenance_scope_keys_resolve_without_treating_them_as_workspace_ids() {
        let scope = physical_scope_from_config(&Config::default());
        let key = scope.id().registry_token().to_string();
        let resolved = physical_scope_for_key(vec![(key.clone(), scope.clone())], &key)
            .expect("physical maintenance key resolves");
        assert!(resolved.id().registry_token() == scope.id().registry_token());
        assert!(resolved.pg_namespace() == scope.pg_namespace());
    }

    #[test]
    fn unknown_maintenance_scope_errors_do_not_include_scope_keys() {
        let scope = physical_scope_from_config(&Config::default());
        let key = scope.id().registry_token().to_string();
        let error = physical_scope_for_key(Vec::new(), &key).expect_err("unknown key");
        assert_eq!(error.to_string(), "unknown maintenance scope");
        assert!(!error.to_string().contains("password="));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn maintenance_duckdb_work_does_not_starve_async_health_and_ready_probes() {
        use std::sync::{Arc, Condvar, Mutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let temp = tempfile::TempDir::new().expect("tempdir");
        let config = Arc::new(crate::test_support::file_backed_test_config(&temp));
        let roles = crate::roles::ThelakeRoleSet::parse("ingest,admin,session-summary,maintenance")
            .expect("writer roles");
        let (router, state) = crate::api::create_router_with_roles(config, None, &roles)
            .await
            .expect("router");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let _ = state.workspace_for_id("").await.expect("warm default");

        let engine = state.workspaces.maintenance_engine().await.expect("engine");
        let (_, physical) = engine
            .physical_scopes()
            .await
            .expect("scopes")
            .into_iter()
            .next()
            .expect("default physical scope");

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let gate_in_maint = Arc::clone(&gate);

        let maint = tokio::spawn(async move {
            engine
                .with_maintenance_conn(&physical, move |conn| {
                    crate::sql::execute_batch_checked(
                        conn,
                        crate::sql::health::readiness_sql().as_str(),
                    )?;
                    let _ = entered_tx.send(());
                    let (lock, cvar) = &*gate_in_maint;
                    let guard = lock.lock().expect("gate lock");
                    let (guard, timeout) = cvar
                        .wait_timeout_while(guard, Duration::from_millis(500), |released| {
                            !*released
                        })
                        .expect("gate wait");
                    if timeout.timed_out() || !*guard {
                        anyhow::bail!("maintenance blocked the Tokio async worker thread");
                    }
                    Ok(())
                })
                .await
        });

        entered_rx
            .await
            .expect("maintenance entered DuckDB session");

        for path in ["/health", "/ready"] {
            let mut stream = tokio::net::TcpStream::connect(addr)
                .await
                .expect("connect probe");
            stream
                .write_all(
                    format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .expect("write probe");
            let mut buf = String::new();
            stream.read_to_string(&mut buf).await.expect("read probe");
            assert!(
                buf.starts_with("HTTP/1.1 200 OK"),
                "expected 200 OK on {path} while maintenance is active, got: {buf}"
            );
        }

        {
            let (lock, cvar) = &*gate;
            *lock.lock().expect("gate lock") = true;
            cvar.notify_all();
        }

        maint
            .await
            .expect("join maintenance")
            .expect("maintenance completed without starving Tokio worker");
        server.abort();
    }

    #[tokio::test]
    async fn isolated_maintenance_reuses_catalog_pool_until_invalidated() {
        let temp = tempfile::TempDir::new().expect("tempdir");
        let mut raw_config = crate::test_support::file_backed_test_config(&temp);
        raw_config.ducklake.workspace_scope_mode =
            crate::workspace_scope::WorkspaceScopeMode::Isolated;
        let config = std::sync::Arc::new(raw_config);
        let roles = crate::roles::ThelakeRoleSet::parse("ingest,admin,session-summary,maintenance")
            .expect("writer roles");
        let (_router, state) = crate::api::create_router_with_roles(config, None, &roles)
            .await
            .expect("router");

        let ws_id = format!("iso-maint-{}", uuid::Uuid::new_v4().simple());
        let ws_schema = format!("iso_maint_{}", uuid::Uuid::new_v4().simple());
        state
            .workspaces
            .provision_scope(crate::workspace::ScopeProvisioningRequest {
                scope_id: ws_id.clone(),
                metadata_schema: ws_schema,
                data_path: temp
                    .path()
                    .join("iso-maint-data")
                    .to_string_lossy()
                    .into_owned(),
            })
            .await
            .expect("provision scope");
        state.workspaces.invalidate(&ws_id);
        assert_eq!(state.workspaces.catalog_pool_count_for_test(), 0);

        let engine = state.workspaces.maintenance_engine().await.expect("engine");
        let reduced = engine
            .reduce_session_summary_for_key(&ws_id, 10)
            .await
            .expect("reduce empty workspace");
        assert_eq!(reduced, 0);
        assert_eq!(
            state.workspaces.catalog_pool_count_for_test(),
            0,
            "empty dirty queue must not cold-open an isolated CatalogPool"
        );

        let resolved = engine.resolve_scope(&ws_id).await.expect("resolve scope");
        let (_, cold_first, _) = engine
            .with_maintenance_conn(&resolved.physical, |_| Ok(()))
            .await
            .expect("first maintenance borrow");
        assert!(cold_first, "first maintenance borrow opens a cold session");
        assert_eq!(state.workspaces.catalog_pool_count_for_test(), 1);

        let (_, cold_second, _) = engine
            .with_maintenance_conn(&resolved.physical, |_| Ok(()))
            .await
            .expect("second maintenance borrow");
        assert!(
            !cold_second,
            "second maintenance borrow must reuse the cached isolated CatalogPool"
        );

        state.workspaces.invalidate(&ws_id);
        assert_eq!(
            state.workspaces.catalog_pool_count_for_test(),
            0,
            "invalidating an isolated workspace without a cached facade must still evict its CatalogPool"
        );

        let resolved_again = engine
            .resolve_scope(&ws_id)
            .await
            .expect("re-resolve scope");
        let (_, cold_third, _) = engine
            .with_maintenance_conn(&resolved_again.physical, |_| Ok(()))
            .await
            .expect("third maintenance borrow");
        assert!(
            cold_third,
            "maintenance borrow after eviction must open a fresh session"
        );
    }

    #[test]
    fn daily_partition_ttl_maintenance_wiring_respects_config_and_fails_closed() {
        use chrono::TimeZone;

        let now = chrono::Utc
            .with_ymd_and_hms(2026, 12, 19, 12, 0, 0)
            .unwrap();
        let tables = [("traces", true), ("logs", false), ("scores", false)];

        // Disabled by default -> emits zero scripts
        let disabled = crate::config::MaintenanceConfig::default();
        assert!(!disabled.daily_partition_ttl_enabled);
        let scripts = super::build_daily_partition_ttl_scripts(
            &disabled,
            "softprobe",
            "default",
            "softprobe",
            "shared",
            Some("holder-1"),
            5,
            now,
            &tables,
        )
        .expect("disabled TTL must succeed with no scripts");
        assert!(scripts.is_empty());

        // Enabled without complete PG reconciliation tables -> MUST fail closed
        let incomplete = crate::config::MaintenanceConfig {
            daily_partition_ttl_enabled: true,
            rolling_case_index_table: Some("pg.public.rolling_case_index".to_string()),
            pinned_mocker_table: None,
            active_replay_traces_table: Some("pg.public.active_replay_traces".to_string()),
            ..Default::default()
        };
        let err = super::build_daily_partition_ttl_scripts(
            &incomplete,
            "softprobe",
            "default",
            "softprobe",
            "shared",
            Some("holder-1"),
            5,
            now,
            &tables,
        )
        .expect_err("incomplete PG reconciliation must fail closed");
        assert!(err.to_string().contains("pinned_mocker"));

        // Enabled with all 3 PG reconciliation tables -> renders fenced TTL + rewrite scripts
        let mut complete = incomplete;
        complete.pinned_mocker_table = Some("pg.public.pinned_mocker".to_string());
        let rendered = super::build_daily_partition_ttl_scripts(
            &complete,
            "softprobe",
            "default",
            "softprobe",
            "shared",
            Some("holder-1"),
            5,
            now,
            &tables,
        )
        .expect("complete TTL config must render scripts");
        assert_eq!(rendered.len(), 3);
        assert!(rendered[0].contains("FROM pg.public.rolling_case_index AS r"));
        assert!(rendered[0].contains("FROM pg.public.pinned_mocker AS p"));
        assert!(rendered[0].contains("FROM pg.public.active_replay_traces AS p"));
        assert!(rendered[0].contains("CALL ducklake_rewrite_data_files("));
        assert_eq!(
            rendered[0]
                .matches("error('maintenance lease lost')")
                .count(),
            2
        );
        assert!(rendered[1].contains("DELETE FROM \"softprobe\".\"shared\".\"logs\""));
        assert!(rendered[2].contains("DELETE FROM \"softprobe\".\"shared\".\"scores\""));

        // Manual pass (lease_holder: None, lease_epoch: 0) MUST still emit competing-lease fence
        let manual = super::build_daily_partition_ttl_scripts(
            &complete,
            "softprobe",
            "default",
            "softprobe",
            "shared",
            None,
            0,
            now,
            &[("logs", false)],
        )
        .expect("manual TTL pass must still fence");
        assert_eq!(manual.len(), 1);
        assert_eq!(
            manual[0].matches("error('maintenance lease lost')").count(),
            2
        );
        assert!(manual[0].contains("(0 = 0 AND NOT EXISTS"));

        // Logs-only scope MUST also fail closed if any PG reconciliation table is missing
        let mut logs_only_incomplete = complete;
        logs_only_incomplete.active_replay_traces_table = None;
        let logs_err = super::build_daily_partition_ttl_scripts(
            &logs_only_incomplete,
            "softprobe",
            "default",
            "softprobe",
            "shared",
            Some("holder-1"),
            5,
            now,
            &[("logs", false)],
        )
        .expect_err("logs-only scope must fail closed without complete PG reconciliation");
        assert!(logs_err.to_string().contains("active_replay_traces"));
    }
}
