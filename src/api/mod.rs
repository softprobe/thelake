// ============================================================================
// TENANT BINDING CONSTITUTION (HARD RULE)
// Tenant identity is allowed only at auth/configuration/instantiation boundaries.
// Operational APIs MUST NOT accept workspace_id parameters.
// After binding tenant context, use tenant-scoped instances/contexts only.
// ============================================================================

pub mod auth;
pub mod control;
pub mod debug_sql;
pub mod error;
pub mod fields;
pub mod health;
pub mod ingest;
pub(crate) mod mapping;
mod otlp_json;
pub mod scores;
pub mod sessions;
pub mod traces;

use crate::authn::WorkspaceAuth;
use crate::compat::loki::loki_routes;
use crate::compat::stubs::compat_stub_routes;
use crate::compat::tempo::tempo_routes;
use crate::config::Config;
use axum::{
    response::Html,
    routing::{get, post},
    Json, Router,
};
use once_cell::sync::Lazy;
use regex::Regex;
use std::sync::Arc;

pub use crate::control_plane::ControlPlaneRuntime;
pub use crate::workspace::{WorkspaceContext, WorkspaceManager};

/// DuckDB catalog miss for optional OTLP/score tables before first ingest.
/// Anchored to the first error line so echoed SQL or policy errors never match.
static MISSING_OPTIONAL_TABLE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(
        r"^Catalog Error:.*Table with name (?:traces|logs|scores|score_configs) does not exist",
    )
    .expect("valid missing-optional-table regex")
});

fn empty_query_result() -> crate::query::QueryResult {
    crate::query::QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        row_count: 0,
    }
}

pub(crate) fn map_missing_optional_table(
    err: anyhow::Error,
) -> anyhow::Result<crate::query::QueryResult> {
    let is_policy_error = err.chain().any(|cause| {
        cause
            .downcast_ref::<crate::sql::ReadOnlySqlError>()
            .is_some()
            || cause
                .downcast_ref::<crate::workspace_scope::SharedScopeError>()
                .is_some()
    });
    if is_policy_error {
        return Err(err);
    }
    let message = err.to_string();
    let first_line = message
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("");
    if MISSING_OPTIONAL_TABLE.is_match(first_line) {
        Ok(empty_query_result())
    } else {
        Err(err)
    }
}

/// Apply [`map_missing_optional_table`] after a typed/`execute_trusted` lake read.
pub(crate) fn map_execute_result(
    result: anyhow::Result<crate::query::QueryResult>,
) -> anyhow::Result<crate::query::QueryResult> {
    match result {
        Ok(rows) => Ok(rows),
        Err(err) => map_missing_optional_table(err),
    }
}

/// Unified application state for Axum router
#[derive(Clone)]
pub struct AppState {
    pub workspaces: Arc<WorkspaceManager>,
}

impl AppState {
    pub async fn workspace_for_auth(
        &self,
        auth: &WorkspaceAuth,
    ) -> anyhow::Result<Arc<WorkspaceContext>> {
        self.workspaces.workspace_for_auth(auth).await
    }

    pub async fn workspace_for_id(
        &self,
        workspace_id: &str,
    ) -> anyhow::Result<Arc<WorkspaceContext>> {
        self.workspaces.workspace_for(workspace_id).await
    }

    /// Execute read-only raw SQL on the workspace-bound query engine (debug `/v1/query/sql` only).
    pub(crate) async fn execute_workspace_scoped_sql(
        &self,
        auth: Option<&WorkspaceAuth>,
        sql: &str,
    ) -> anyhow::Result<crate::query::QueryResult> {
        let workspace_id = auth.map(|a| a.workspace_id.as_str()).unwrap_or("");
        let ws = self.workspaces.workspace_for(workspace_id).await?;
        map_execute_result(ws.query().execute_read_only_query(sql).await)
    }
}

/// HTTP router + [`AppState`]. Per-workspace DuckLake/query engines are created
/// lazily on first request via [`WorkspaceManager`].
pub async fn create_router(
    config: Arc<Config>,
    control_plane: Option<ControlPlaneRuntime>,
) -> anyhow::Result<(Router, AppState)> {
    create_router_with_roles(config, control_plane, &crate::roles::ThelakeRoleSet::all()).await
}

/// Role-filtered HTTP router + [`AppState`].
///
/// `/health` and `/ready` are always mounted so worker-only pods pass probes.
pub async fn create_router_with_roles(
    config: Arc<Config>,
    control_plane: Option<ControlPlaneRuntime>,
    roles: &crate::roles::ThelakeRoleSet,
) -> anyhow::Result<(Router, AppState)> {
    create_router_with_runtime_roles(config, control_plane, roles, roles).await
}

/// Construct storage lanes independently of the HTTP routes exposed to callers.
/// Runtime roles must include every role used by the exposed routes.
pub async fn create_router_with_runtime_roles(
    config: Arc<Config>,
    control_plane: Option<ControlPlaneRuntime>,
    roles: &crate::roles::ThelakeRoleSet,
    runtime_roles: &crate::roles::ThelakeRoleSet,
) -> anyhow::Result<(Router, AppState)> {
    create_router_with_runtime_roles_and_hooks(
        config,
        control_plane,
        roles,
        runtime_roles,
        Vec::new(),
    )
    .await
}

/// Build a role-filtered router with extra workspace span commit hooks.
pub async fn create_router_with_roles_and_hooks(
    config: Arc<Config>,
    control_plane: Option<ControlPlaneRuntime>,
    roles: &crate::roles::ThelakeRoleSet,
    hooks: Vec<Arc<dyn crate::ingest::SpanCommitHook>>,
) -> anyhow::Result<(Router, AppState)> {
    create_router_with_runtime_roles_and_hooks(config, control_plane, roles, roles, hooks).await
}

/// Build a role-filtered router with separate storage lanes and span commit hooks.
/// Runtime roles must include every role used by the exposed routes.
pub async fn create_router_with_runtime_roles_and_hooks(
    config: Arc<Config>,
    control_plane: Option<ControlPlaneRuntime>,
    roles: &crate::roles::ThelakeRoleSet,
    runtime_roles: &crate::roles::ThelakeRoleSet,
    hooks: Vec<Arc<dyn crate::ingest::SpanCommitHook>>,
) -> anyhow::Result<(Router, AppState)> {
    let shared_mode =
        config.ducklake.workspace_scope_mode == crate::workspace_scope::WorkspaceScopeMode::Shared;
    let workspace_manager = Arc::new(
        WorkspaceManager::connect_with_roles_and_hooks(
            config,
            control_plane.clone(),
            runtime_roles,
            hooks,
        )
        .await?,
    );
    let state = AppState {
        workspaces: workspace_manager,
    };

    let ducklake = &state.workspaces.config().ducklake;
    state
        .workspaces
        .provision_scope(crate::workspace::ScopeProvisioningRequest {
            scope_id: crate::workspace_scope::DEFAULT_WORKSPACE_ID.to_string(),
            metadata_schema: ducklake.effective_metadata_schema().to_string(),
            data_path: ducklake.data_path.clone(),
        })
        .await
        .map_err(|error| anyhow::anyhow!("configured lake binding: {error}"))?;

    if shared_mode {
        state
            .workspaces
            .open_configured_lake()
            .await
            .map_err(|error| anyhow::anyhow!("shared DuckLake startup gate: {error}"))?;
        if runtime_roles.has_maintenance() {
            state
                .workspaces
                .maintenance_engine()
                .await?
                .validate_startup()
                .await
                .map_err(|error| anyhow::anyhow!("shared maintenance startup gate: {error}"))?;
        }
    } else if crate::config::extract_sqlite_catalog_path(&ducklake.metadata_path).is_some() {
        // R11 P1-01: Force physical §1.4 clean-catalog preflight on the configured SQLite catalog
        // BEFORE router construction returns so incompatible/legacy catalogs fail closed before
        // any HTTP or gRPC listener can bind.
        state
            .workspaces
            .workspace_for(crate::workspace_scope::DEFAULT_WORKSPACE_ID)
            .await
            .map_err(|error| anyhow::anyhow!("SQLite DuckLake startup gate: {error}"))?;
    }

    let mut router = Router::new()
        .route("/health", get(health::health_check))
        .route("/ready", get(health::ready_check));

    if roles.has_ingest() {
        router = router
            .route("/v1/traces", post(ingest::ingest_traces))
            .route("/v1/logs", post(ingest::ingest_logs))
            .route("/v1/scores", post(scores::create_score));
    }

    if roles.has_admin() {
        router = router
            .route(
                "/v1/score-configs",
                get(scores::list_score_configs).post(scores::create_score_config),
            )
            .merge(control::admin_routes());
    }

    if roles.has_query() {
        router = router
            .route("/openapi.json", get(openapi_spec))
            .route("/swagger", get(swagger_ui))
            .route("/v1/traces/search", post(traces::search_traces))
            .route("/v1/traces/details", post(traces::trace_details_post))
            .route("/v1/traces/{trace_id}", get(traces::get_trace))
            .route("/v1/spans/search", post(traces::search_spans))
            .route("/v1/spans/{span_id}", get(traces::get_span))
            .route("/v1/sessions/search", post(sessions::search_sessions))
            .route("/v1/sessions/details", post(sessions::session_details_post))
            .route(
                "/v1/sessions/summary/rebuild",
                post(sessions::rebuild_session_summary),
            )
            .route("/v1/sessions/{session_id}", get(sessions::get_session))
            .route(
                "/v1/sessions/{session_id}/recording",
                get(sessions::get_session_recording),
            )
            .route("/v1/fields", get(fields::fields))
            .route("/v1/fields/{field}/values", get(fields::field_values))
            .route("/v1/query/sql", post(debug_sql::execute_sql))
            .merge(loki_routes())
            .merge(tempo_routes())
            .merge(compat_stub_routes());
    }

    let mut router = router.with_state(state.clone());
    if roles.has_query() {
        router = router
            // Landing page last: explicit `/`, CSS/JS, robots/sitemap/llms, `/assets/*`
            // only — must not shadow `/v1/*`, `/health`, `/ready`, OpenAPI, or swagger.
            .merge(crate::website::routes());
    }

    Ok((router, state))
}

async fn openapi_spec() -> Json<serde_json::Value> {
    static SPEC: Lazy<serde_json::Value> = Lazy::new(|| {
        let mut spec: serde_json::Value =
            serde_yaml::from_str(include_str!("../../docs/reference/openapi.yaml"))
                .expect("docs/reference/openapi.yaml must parse as OpenAPI JSON");
        if let Some(info) = spec.get_mut("info").and_then(|v| v.as_object_mut()) {
            info.insert(
                "version".to_string(),
                serde_json::Value::String(env!("CARGO_PKG_VERSION").to_string()),
            );
        }
        spec
    });
    Json(SPEC.clone())
}

async fn swagger_ui() -> Html<&'static str> {
    Html(
        r##"<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <title>thelake API</title>
    <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
  </head>
  <body>
    <div id="swagger-ui"></div>
    <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
    <script>
      window.ui = SwaggerUIBundle({ url: "/openapi.json", dom_id: "#swagger-ui" });
    </script>
  </body>
</html>"##,
    )
}

#[cfg(test)]
mod unit_tests;
