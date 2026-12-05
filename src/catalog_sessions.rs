//! Process-wide registry of [`CatalogPool`]s, owned by `WorkspaceManager`.
//!
//! Shared mode serves one physical catalog, so it holds one pool and rejects
//! any other scope. Isolated mode retains one pool per physical scope so
//! background maintenance and session-summary passes reuse attached DuckDB
//! sessions across ticks until `WorkspaceManager::invalidate` evicts the scope.

use crate::config::Config;
use crate::roles::ThelakeRoleSet;
use crate::storage::ducklake::physical_scope::ScopeId;
use crate::storage::ducklake::{CatalogPool, CatalogPoolLanes, DevReset, PhysicalScope};
use crate::workspace::DuckLakeScopeResolver;
use crate::workspace_scope::WorkspaceScopeMode;
use anyhow::{bail, Result};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

struct IsolatedRegistry {
    pools: HashMap<ScopeId, Arc<CatalogPool>>,
    by_workspace: HashMap<String, ScopeId>,
    evict_epoch: u64,
}

enum Registry {
    Shared(OnceLock<Arc<CatalogPool>>),
    Isolated(Mutex<IsolatedRegistry>),
}

struct Inner {
    config: Arc<Config>,
    resolver: DuckLakeScopeResolver,
    lanes: CatalogPoolLanes,
    registry: Registry,
    creating: tokio::sync::Mutex<()>,
    /// Scopes whose dev reset already ran on this registry. A later pool open
    /// must not wipe the lake again.
    reset_done: Mutex<HashSet<ScopeId>>,
}

#[derive(Clone)]
pub(crate) struct CatalogSessions {
    inner: Arc<Inner>,
}

impl CatalogSessions {
    pub(crate) fn new(config: Arc<Config>, resolver: DuckLakeScopeResolver) -> Self {
        Self::new_with_roles(config, resolver, &ThelakeRoleSet::all())
    }

    pub(crate) fn new_with_roles(
        config: Arc<Config>,
        resolver: DuckLakeScopeResolver,
        roles: &ThelakeRoleSet,
    ) -> Self {
        let registry = match config.ducklake.workspace_scope_mode {
            WorkspaceScopeMode::Shared => Registry::Shared(OnceLock::new()),
            WorkspaceScopeMode::Isolated => Registry::Isolated(Mutex::new(IsolatedRegistry {
                pools: HashMap::new(),
                by_workspace: HashMap::new(),
                evict_epoch: 0,
            })),
        };
        Self {
            inner: Arc::new(Inner {
                config,
                resolver,
                lanes: CatalogPoolLanes::for_roles(roles),
                registry,
                creating: tokio::sync::Mutex::new(()),
                reset_done: Mutex::new(HashSet::new()),
            }),
        }
    }

    pub(crate) async fn pool_for(&self, scope: &PhysicalScope) -> Result<Arc<CatalogPool>> {
        match &self.inner.registry {
            Registry::Shared(cell) => {
                if scope.id() != self.inner.resolver.default_physical_scope().id() {
                    bail!(
                        "shared workspace scope mode serves one physical scope; {scope} is not it"
                    );
                }
                if let Some(pool) = cell.get() {
                    return Ok(Arc::clone(pool));
                }
                let _creating = self.inner.creating.lock().await;
                if let Some(pool) = cell.get() {
                    return Ok(Arc::clone(pool));
                }
                let pool = self.create(scope).await?;
                Ok(Arc::clone(cell.get_or_init(|| pool)))
            }
            Registry::Isolated(reg) => {
                let id = scope.id();
                if let Some(pool) = live_pool(reg, &id) {
                    return Ok(pool);
                }
                let _creating = self.inner.creating.lock().await;
                let epoch = {
                    let reg = reg.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(pool) = reg.pools.get(&id).cloned() {
                        return Ok(pool);
                    }
                    reg.evict_epoch
                };
                let pool = self.create(scope).await?;
                let mut reg = reg.lock().unwrap_or_else(|p| p.into_inner());
                if reg.evict_epoch == epoch {
                    reg.pools.insert(id, Arc::clone(&pool));
                }
                Ok(pool)
            }
        }
    }

    pub(crate) fn bind_workspace(&self, workspace_id: &str, scope: &PhysicalScope) {
        if let Registry::Isolated(reg) = &self.inner.registry {
            let bound_id = crate::workspace_scope::effective_workspace_id(workspace_id);
            let mut reg = reg.lock().unwrap_or_else(|p| p.into_inner());
            let next_id = scope.id();
            if let Some(prev_id) = reg
                .by_workspace
                .insert(bound_id.to_string(), next_id.clone())
            {
                if prev_id != next_id {
                    reg.pools.remove(&prev_id);
                    reg.evict_epoch = reg.evict_epoch.wrapping_add(1);
                }
            }
        }
    }

    pub(crate) fn evict(&self, scope: &PhysicalScope) {
        if let Registry::Isolated(reg) = &self.inner.registry {
            let mut reg = reg.lock().unwrap_or_else(|p| p.into_inner());
            reg.pools.remove(&scope.id());
            reg.evict_epoch = reg.evict_epoch.wrapping_add(1);
        }
    }

    pub(crate) fn evict_workspace(&self, workspace_id: &str) {
        if let Registry::Isolated(reg) = &self.inner.registry {
            let bound_id = crate::workspace_scope::effective_workspace_id(workspace_id);
            let mut reg = reg.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(id) = reg.by_workspace.remove(bound_id) {
                reg.pools.remove(&id);
            }
            reg.evict_epoch = reg.evict_epoch.wrapping_add(1);
        }
    }

    /// The dev reset belongs to the first pool open on this registry. A second
    /// workspace, and a later reopen after eviction, must not wipe the lake. A
    /// new `CatalogSessions` still resets once.
    async fn create(&self, scope: &PhysicalScope) -> Result<Arc<CatalogPool>> {
        let already_reset = self
            .inner
            .reset_done
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(&scope.id());
        let reset = if CatalogPool::dev_reset_requested() && !already_reset {
            let schema = scope.pg_namespace();
            Some(DevReset {
                telemetry: self
                    .inner
                    .resolver
                    .load_active_telemetry_columns_manifests_for_scope(schema)
                    .await?,
                business: self
                    .inner
                    .resolver
                    .load_active_business_table_manifests_for_scope(schema)
                    .await?,
            })
        } else {
            None
        };
        let pool = CatalogPool::open_with_lanes(&self.inner.config, scope, reset, self.inner.lanes)
            .await?;
        if CatalogPool::dev_reset_requested() {
            self.inner
                .reset_done
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(scope.id());
        }
        Ok(pool)
    }

    fn live_pools(&self) -> Vec<Arc<CatalogPool>> {
        match &self.inner.registry {
            Registry::Shared(cell) => cell.get().cloned().into_iter().collect(),
            Registry::Isolated(reg) => reg
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .pools
                .values()
                .cloned()
                .collect(),
        }
    }

    pub(crate) fn pool_count_for_test(&self) -> usize {
        self.live_pools().len()
    }

    pub(crate) fn session_count_for_test(&self) -> usize {
        self.live_pools()
            .iter()
            .map(|pool| pool.session_count_for_test())
            .sum()
    }
}

fn live_pool(reg: &Mutex<IsolatedRegistry>, id: &ScopeId) -> Option<Arc<CatalogPool>> {
    reg.lock()
        .unwrap_or_else(|p| p.into_inner())
        .pools
        .get(id)
        .cloned()
}
