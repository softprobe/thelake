use crate::api::auth::parse_bearer;
use crate::api::AppState;
use crate::authn::WorkspaceAuth;
use crate::promotion::{
    business_current_view_name, business_physical_table_name, parse_promotion_manifest,
    BusinessApplyError, BusinessTableManifest, PromotionDataType, PromotionManifest,
    TelemetryColumnsManifest, TelemetryTable,
};
use crate::workspace::ScopeProvisioningRequest;
use crate::workspace_scope::{SharedScopeError, WorkspaceScopeMode};
use axum::{
    extract::{Extension, Path, State},
    http::{header, HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{delete, get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::json;

fn admin_provision_token_matches(token: &str) -> bool {
    let Ok(want) = std::env::var("SOFTPROBE_ADMIN_API_KEY") else {
        return false;
    };
    let want = want.trim();
    !want.is_empty() && want == token.trim()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkspaceProvisionHttpRequest {
    workspace_id: String,
    #[serde(default)]
    storage_hints: Option<WorkspaceStorageHintsBody>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkspaceStorageHintsBody {
    ducklake_metadata_schema: Option<String>,
    ducklake_data_path: Option<String>,
    gcs_bucket: Option<String>,
}

/// `POST /v1/workspaces` — admin-only tenant provisioning.
async fn v1_provision_scope(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<WorkspaceProvisionHttpRequest>,
) -> Result<impl IntoResponse, (StatusCode, Json<serde_json::Value>)> {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": {"code": "unauthorized", "message": "Authorization header required"}})),
        ))?;
    let token = parse_bearer(auth).ok_or((
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": {"code": "unauthorized", "message": "Bearer token required"}})),
    ))?;
    if !admin_provision_token_matches(&token) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(
                json!({"error": {"code": "admin_required", "message": "admin API key required for tenant provisioning"}}),
            ),
        ));
    }

    let workspace_id = match crate::softprobe_assertion::parse_workspace_id(&body.workspace_id) {
        Ok(id) => id,
        Err(err) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": {
                        "code": "invalid_request",
                        "message": err.to_string()
                    }
                })),
            ));
        }
    };
    if crate::self_monitoring::is_reserved_workspace_id(&workspace_id) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": {
                    "code": "reserved_workspace_id",
                    "message": "workspaceId is reserved for self-monitoring and cannot be provisioned via POST /v1/workspaces"
                }
            })),
        ));
    }

    let workspaces = &state.workspaces;

    let default_ducklake = &workspaces.config().ducklake;
    let hints = body.storage_hints.unwrap_or_default();
    let default_schema = default_ducklake.effective_metadata_schema();
    let is_sqlite =
        crate::config::extract_sqlite_catalog_path(&default_ducklake.metadata_path).is_some();
    let metadata_schema = if is_sqlite {
        "main".to_string()
    } else {
        hints
            .ducklake_metadata_schema
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(default_schema)
            .to_string()
    };
    let data_path = hints
        .ducklake_data_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default_ducklake.data_path)
        .to_string();
    if metadata_schema.is_empty() || data_path.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(
                json!({"error": {"code": "invalid_request", "message": "storageHints.ducklakeMetadataSchema and ducklakeDataPath are required"}}),
            ),
        ));
    }

    if let Ok(existing) = workspaces.scope_storage_hints(&workspace_id).await {
        if existing.matches_warehouse_hints(&metadata_schema, &data_path) {
            let mut scope = json!({
                "ducklakeMetadataSchema": existing.metadata_schema,
                "ducklakeDataPath": existing.data_path,
            });
            if let Some(b) = hints.gcs_bucket.as_ref().filter(|s| !s.trim().is_empty()) {
                scope["gcsBucket"] = json!(b);
            }
            return Ok(Json(json!({
                "version": 1,
                "workspaceId": workspace_id,
                "status": "exists",
                "scope": scope
            })));
        }
        return Err((
            StatusCode::CONFLICT,
            Json(
                json!({"error": {"code": "workspace_scope_conflict", "message": "workspace exists with different storage scope"}}),
            ),
        ));
    }

    let scope = workspaces
        .provision_scope(ScopeProvisioningRequest {
            scope_id: workspace_id.clone(),
            metadata_schema: metadata_schema.clone(),
            data_path: data_path.clone(),
        })
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": {"code": "provision_failed", "message": e.to_string()}})),
            )
        })?;

    let mut scope_json = json!({
        "ducklakeMetadataSchema": scope.metadata_schema,
        "ducklakeDataPath": scope.data_path,
    });
    if let Some(b) = hints.gcs_bucket.as_ref().filter(|s| !s.trim().is_empty()) {
        scope_json["gcsBucket"] = json!(b);
    }

    state.workspaces.invalidate(&workspace_id);

    Ok(Json(json!({
        "version": 1,
        "workspaceId": workspace_id,
        "status": "created",
        "scope": scope_json
    })))
}

/// `DELETE /v1/workspaces/:workspace_id` — admin-only, durable purge request.
async fn v1_delete_workspace(
    State(state): State<AppState>,
    Path(raw_workspace_id): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, Json<serde_json::Value>)> {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": {"code": "unauthorized", "message": "Authorization header required"}})),
        ))?;
    let token = parse_bearer(auth).ok_or((
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": {"code": "unauthorized", "message": "Bearer token required"}})),
    ))?;
    if !admin_provision_token_matches(&token) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(
                json!({"error": {"code": "admin_required", "message": "admin API key required for workspace deletion"}}),
            ),
        ));
    }

    let workspace_id =
        crate::softprobe_assertion::parse_workspace_id(&raw_workspace_id).map_err(|err| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": {"code": "invalid_request", "message": err.to_string()}})),
            )
        })?;
    if crate::self_monitoring::is_reserved_workspace_id(&raw_workspace_id) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(
                json!({"error": {"code": "reserved_workspace_id", "message": "reserved workspaces cannot be deleted"}}),
            ),
        ));
    }

    let status = state
        .workspaces
        .request_shared_workspace_deletion(&workspace_id)
        .await
        .map_err(|error| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": {"code": "workspace_delete_failed", "message": error.to_string()}})),
            )
        })?;

    let http_status = if status == "deleted" {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((
        http_status,
        Json(json!({
            "version": 1,
            "workspaceId": workspace_id,
            "status": status
        })),
    ))
}

/// `GET /v1/workspaces/:workspace_id/deletion` — admin-only purge status.
async fn v1_workspace_deletion_status(
    State(state): State<AppState>,
    Path(raw_workspace_id): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, Json<serde_json::Value>)> {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": {"code": "unauthorized", "message": "Authorization header required"}})),
        ))?;
    let token = parse_bearer(auth).ok_or((
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": {"code": "unauthorized", "message": "Bearer token required"}})),
    ))?;
    if !admin_provision_token_matches(&token) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(
                json!({"error": {"code": "admin_required", "message": "admin API key required for workspace deletion status"}}),
            ),
        ));
    }

    let workspace_id =
        crate::softprobe_assertion::parse_workspace_id(&raw_workspace_id).map_err(|err| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": {"code": "invalid_request", "message": err.to_string()}})),
            )
        })?;
    let status = state
        .workspaces
        .shared_workspace_deletion_status(&workspace_id)
        .await
        .map_err(|error| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": {"code": "workspace_status_failed", "message": error.to_string()}})),
            )
        })?;
    let Some(status) = status else {
        return Err((
            StatusCode::NOT_FOUND,
            Json(
                json!({"error": {"code": "workspace_not_found", "message": "workspace deletion was not requested"}}),
            ),
        ));
    };
    Ok(Json(json!({
        "version": 1,
        "workspaceId": workspace_id,
        "status": status
    })))
}

async fn v1_meta() -> impl IntoResponse {
    Json(json!({
        "runtimeVersion": env!("CARGO_PKG_VERSION"),
        "specVersion": "http-control-api@v1",
        "schemaVersion": "1"
    }))
}

pub fn admin_routes() -> Router<AppState> {
    Router::new()
        .route("/v1/workspaces", post(v1_provision_scope))
        .route("/v1/workspaces/{workspace_id}", delete(v1_delete_workspace))
        .route(
            "/v1/workspaces/{workspace_id}/deletion",
            get(v1_workspace_deletion_status),
        )
        .route("/v1/meta", get(v1_meta))
        .route("/v1/data/ducklake-connection", get(v1_ducklake_connection))
        .route("/v1/promotions/apply", post(v1_promotions_apply))
        .route(
            "/v1/promotions/recommendations",
            get(v1_promotions_recommendations),
        )
        .route(
            "/v1/promotions/recommendations/approve",
            post(v1_promotions_approve),
        )
}

async fn v1_ducklake_connection(
    State(state): State<AppState>,
    Extension(auth): Extension<WorkspaceAuth>,
) -> Result<impl IntoResponse, (StatusCode, Json<serde_json::Value>)> {
    if state.workspaces.config().ducklake.workspace_scope_mode == WorkspaceScopeMode::Shared {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({
                "error": {
                    "code": "shared_scope_connection_unavailable",
                    "message": "direct DuckLake connection material is unavailable in shared scope mode"
                }
            })),
        ));
    }
    match state
        .workspaces
        .ducklake_connection_material_for(&auth)
        .await
    {
        Ok(material) => Ok(Json(material)),
        Err(err) => Err((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": {
                    "code": "ducklake_connection_unavailable",
                    "message": err
                }
            })),
        )),
    }
}

#[derive(Debug, Deserialize)]
struct PromotionApplyRequest {
    #[serde(rename = "manifestYaml")]
    manifest_yaml: String,
}

async fn v1_promotions_apply(
    State(state): State<AppState>,
    Extension(tenant): Extension<WorkspaceAuth>,
    Json(req): Json<PromotionApplyRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let manifest = parse_promotion_manifest(&req.manifest_yaml).map_err(|err| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({
                "error": {
                    "code": err.code(),
                    "message": err.to_string()
                }
            })),
        )
    })?;
    match manifest {
        PromotionManifest::TelemetryColumns(spec) => {
            apply_telemetry_promotion(state, tenant, req.manifest_yaml, spec).await
        }
        PromotionManifest::BusinessTable(spec) => {
            apply_business_table_promotion(state, tenant, req.manifest_yaml, spec).await
        }
    }
}

async fn apply_telemetry_promotion(
    state: AppState,
    auth: WorkspaceAuth,
    manifest_yaml: String,
    spec: TelemetryColumnsManifest,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    apply_telemetry_promotion_inner(state, auth, manifest_yaml, spec, false).await
}

async fn apply_telemetry_promotion_inner(
    state: AppState,
    auth: WorkspaceAuth,
    manifest_yaml: String,
    spec: TelemetryColumnsManifest,
    strict_delta: bool,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let ws = state
        .workspace_for_auth(&auth)
        .await
        .map_err(|err| promotion_apply_error("ducklake_scope_unavailable", err))?;
    let tables = telemetry_table_names(&spec.target.tables);
    let apply_res = if strict_delta {
        ws.admin()
            .apply_and_record_telemetry_promotion_delta(&spec, &tables)
            .await
    } else {
        ws.admin()
            .apply_and_record_telemetry_promotion(&manifest_yaml, &spec, &tables)
            .await
    };
    apply_res.map_err(|err| {
        if let Some(val_err) = err.downcast_ref::<crate::promotion::PromotionValidationError>() {
            let status = match val_err.code() {
                "column_type_conflict"
                | "column_nullability_conflict"
                | "column_already_exists"
                | "merge_conflicting_duplicate_column" => StatusCode::CONFLICT,
                _ => StatusCode::UNPROCESSABLE_ENTITY,
            };
            return (
                status,
                Json(json!({
                    "error": {
                        "code": val_err.code(),
                        "message": val_err.to_string(),
                        "path": val_err.path()
                    }
                })),
            );
        }
        promotion_apply_error_preserving_shared_scope("promotion_schema_apply_failed", err)
    })?;
    Ok(Json(json!({
        "specVersion": "softprobe.promotion.apply.v1",
        "applied": true,
        "target": {
            "kind": "telemetry_columns",
            "tables": tables
        },
        "schemaChanges": telemetry_schema_changes(&spec)
    })))
}

async fn v1_promotions_recommendations(
    State(state): State<AppState>,
    Extension(auth): Extension<WorkspaceAuth>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let ws = state
        .workspace_for_auth(&auth)
        .await
        .map_err(|err| promotion_apply_error("ducklake_scope_unavailable", err))?;
    let active = ws
        .admin()
        .load_active_telemetry_promotions()
        .await
        .map_err(|err| promotion_apply_error("promotion_load_failed", err))?;
    let usage = state
        .workspaces
        .promotion_usage()
        .snapshot(&auth.workspace_id);
    let recommendations =
        crate::promotion_recommendations::build_recommendations(&ws, &usage, &active)
            .await
            .map_err(|err| promotion_apply_error("promotion_recommendation_failed", err))?;
    let active_columns = crate::promotion_recommendations::active_promoted_views(&active);
    Ok(Json(json!({
        "specVersion": "softprobe.promotion.recommendations.v1",
        "activeColumns": active_columns,
        "recommendations": recommendations
    })))
}

async fn v1_promotions_approve(
    State(state): State<AppState>,
    Extension(auth): Extension<WorkspaceAuth>,
    Json(req): Json<crate::promotion_recommendations::ApprovePromotionRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let key = req.attribute_key.trim();
    if key.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(
                json!({"error": {"code": "invalid_request", "message": "attributeKey must not be empty"}}),
            ),
        ));
    }
    let col_name = req
        .column_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| crate::promotion_recommendations::suggest_column_name(req.source, key));
    let data_type = match req.data_type.as_deref() {
        Some(raw) => crate::promotion_recommendations::parse_promotion_data_type(raw).ok_or_else(
            || {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": {"code": "invalid_request", "message": "unsupported promotion dataType"}})),
                )
            },
        )?,
        None => crate::promotion::PromotionDataType::String,
    };
    // R2 P1-15: Build ONLY the 1-column delta manifest and merge it against the live active
    // manifest INSIDE the Postgres promotion transaction lock — NEVER load/expand a stale
    // pre-lock snapshot that could revert a concurrent mapping update on an unrelated column!
    let delta_spec = TelemetryColumnsManifest {
        target: crate::promotion::TelemetryColumnsTarget {
            tables: vec![req.table.to_telemetry_table()],
        },
        columns: vec![crate::promotion::PromotionColumn {
            name: col_name,
            data_type,
            nullable: true,
            source: req.source.to_promotion_source(key.to_string()),
        }],
    };
    let manifest_yaml = crate::promotion::telemetry_columns_manifest_to_yaml(&delta_spec);
    let manifest = parse_promotion_manifest(&manifest_yaml).map_err(|err| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"error": {"code": err.code(), "message": err.to_string()}})),
        )
    })?;
    let PromotionManifest::TelemetryColumns(spec) = manifest else {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(
                json!({"error": {"code": "internal_error", "message": "unexpected manifest kind"}}),
            ),
        ));
    };
    apply_telemetry_promotion_inner(state, auth, manifest_yaml, spec, true).await
}

async fn apply_business_table_promotion(
    state: AppState,
    auth: WorkspaceAuth,
    manifest_yaml: String,
    spec: BusinessTableManifest,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let ws = state
        .workspace_for_auth(&auth)
        .await
        .map_err(|err| promotion_apply_error("ducklake_scope_unavailable", err))?;
    ws.admin()
        .apply_business_promotion_guarded(&manifest_yaml, &spec)
        .await
        .map_err(|err| match err {
            BusinessApplyError::Incompatible(e) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({
                    "error": {
                        "code": e.code(),
                        "message": e.to_string(),
                        "path": e.path()
                    }
                })),
            ),
            BusinessApplyError::Other(e) => {
                promotion_apply_error_preserving_shared_scope("promotion_schema_apply_failed", e)
            }
        })?;
    Ok(Json(json!({
        "specVersion": "softprobe.promotion.apply.v1",
        "applied": true,
        "target": {
            "kind": "business_table",
            "table": spec.target.table,
            "version": spec.target.version
        },
        "schemaChanges": business_schema_changes(&spec)
    })))
}

fn promotion_apply_error(
    code: &'static str,
    err: anyhow::Error,
) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "error": {
                "code": code,
                "message": err.to_string()
            }
        })),
    )
}

fn promotion_apply_error_preserving_shared_scope(
    fallback_code: &'static str,
    err: anyhow::Error,
) -> (StatusCode, Json<serde_json::Value>) {
    let code = err
        .downcast_ref::<SharedScopeError>()
        .map(|error| error.code().as_str())
        .unwrap_or(fallback_code);
    promotion_apply_error(code, err)
}

fn telemetry_table_names(tables: &[TelemetryTable]) -> Vec<String> {
    tables
        .iter()
        .map(|table| match table {
            TelemetryTable::Traces => "traces",
            TelemetryTable::Logs => "logs",
        })
        .map(str::to_string)
        .collect()
}

fn telemetry_schema_changes(spec: &TelemetryColumnsManifest) -> Vec<serde_json::Value> {
    let mut changes = Vec::new();
    for table in telemetry_table_names(&spec.target.tables) {
        for col in &spec.columns {
            changes.push(json!({
                "table": table,
                "action": "add_column",
                "column": col.name,
                "type": promotion_type_name(&col.data_type),
                "nullable": col.nullable
            }));
        }
    }
    changes
}

fn business_schema_changes(spec: &BusinessTableManifest) -> Vec<serde_json::Value> {
    let table = business_physical_table_name(spec);
    let view = business_current_view_name(spec);
    vec![
        json!({
            "action": "create_table",
            "table": table
        }),
        json!({
            "action": "create_or_replace_view",
            "view": view,
            "sourceTable": table
        }),
    ]
}

fn promotion_type_name(data_type: &PromotionDataType) -> &'static str {
    match data_type {
        PromotionDataType::String => "string",
        PromotionDataType::Bool => "bool",
        PromotionDataType::Int64 => "int64",
        PromotionDataType::Double => "double",
        PromotionDataType::Decimal => "decimal",
        PromotionDataType::Timestamp => "timestamp",
        PromotionDataType::Json => "json",
    }
}

#[cfg(test)]
mod tests {
    use crate::authn::WorkspaceAuth;
    use crate::config::Config;
    use crate::storage::ducklake::PhysicalScope;
    use crate::workspace::DuckLakeConnectionMaterial;
    use std::sync::{Mutex, OnceLock};

    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

    #[test]
    fn ducklake_connection_material_uses_tenant_scope_not_config_overrides() {
        let _guard = env_lock();
        std::env::remove_var("GCS_HMAC_ACCESS_KEY_ID");
        std::env::remove_var("GCS_HMAC_SECRET");

        let mut config = Config::default();
        config.ducklake.metadata_path =
            "host=pg port=5432 dbname=ducklake user=reader password=secret".to_string();
        config.ducklake.data_path = "./warehouse/ducklake/data/".to_string();
        config.ducklake.metadata_schema = "tenant_meta".to_string();

        let tenant = WorkspaceAuth {
            workspace_id: "tenant-123".to_string(),
            bucket_name: "softprobe-tenant-bucket".to_string(),
            dataset_id: "ignored".to_string(),
            agent_id: None,
            agent_name: None,
        };
        let scope = PhysicalScope::new(
            "host=pg port=5432 dbname=ducklake user=reader password=secret".to_string(),
            "./warehouse/ducklake/data/".to_string(),
            "softprobe".to_string(),
            "tenant_tenant_123".to_string(),
        );

        let material = DuckLakeConnectionMaterial::from_workspace_scope(&tenant, &scope, &config)
            .expect("connection material");
        assert_eq!(material.version, 1);
        assert_eq!(material.workspace_id, "tenant-123");
        assert_eq!(
            material.ducklake_pg_uri,
            "host=pg port=5432 dbname=ducklake user=reader password=secret"
        );
        assert_eq!(material.ducklake_metadata_schema, "tenant_tenant_123");
        assert_eq!(material.ducklake_data_path, "./warehouse/ducklake/data/");
        assert_eq!(material.gcs_bucket, "softprobe-tenant-bucket");
        assert_eq!(material.gcs_hmac_access_key_id, "");
        assert_eq!(material.gcs_hmac_secret, "");
        assert_eq!(material.session_token, "");
        assert_eq!(material.schema_version, "1");
    }

    #[test]
    fn ducklake_connection_material_reads_hmac_from_environment() {
        let _guard = env_lock();
        std::env::set_var("GCS_HMAC_ACCESS_KEY_ID", "access-id");
        std::env::set_var("GCS_HMAC_SECRET", "secret-value");

        let mut config = Config::default();
        config.ducklake.metadata_path =
            "host=pg port=5432 dbname=ducklake user=reader password=secret".to_string();

        let tenant = WorkspaceAuth {
            workspace_id: "tenant-123".to_string(),
            bucket_name: "softprobe-tenant-bucket".to_string(),
            dataset_id: "ignored".to_string(),
            agent_id: None,
            agent_name: None,
        };
        let scope = PhysicalScope::new(
            "host=pg port=5432 dbname=ducklake user=reader password=secret".to_string(),
            "gs://bucket/ducklake/data/".to_string(),
            "softprobe".to_string(),
            "tenant_tenant_123".to_string(),
        );

        let material = DuckLakeConnectionMaterial::from_workspace_scope(&tenant, &scope, &config)
            .expect("connection material");
        assert_eq!(material.ducklake_metadata_schema, "tenant_tenant_123");
        assert_eq!(material.ducklake_data_path, "gs://bucket/ducklake/data/");
        assert_eq!(material.gcs_hmac_access_key_id, "access-id");
        assert_eq!(material.gcs_hmac_secret, "secret-value");
        assert_eq!(material.session_token, "");

        std::env::remove_var("GCS_HMAC_ACCESS_KEY_ID");
        std::env::remove_var("GCS_HMAC_SECRET");
    }

    #[test]
    fn ducklake_connection_material_includes_s3_session_token() {
        let _guard = env_lock();
        std::env::set_var("AWS_ACCESS_KEY_ID", "AKIATEST");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "secret-test");
        std::env::set_var("AWS_SESSION_TOKEN", "session-test-token");
        std::env::remove_var("GCS_HMAC_ACCESS_KEY_ID");
        std::env::remove_var("GCS_HMAC_SECRET");

        let mut config = Config::default();
        config.ducklake.metadata_path =
            "host=pg port=5432 dbname=ducklake user=reader password=secret".to_string();
        config.object_store.region = "us-west-2".to_string();

        let tenant = WorkspaceAuth {
            workspace_id: "tenant-123".to_string(),
            bucket_name: "softprobe-tenant-bucket".to_string(),
            dataset_id: "ignored".to_string(),
            agent_id: None,
            agent_name: None,
        };
        let scope = PhysicalScope::new(
            "host=pg port=5432 dbname=ducklake user=reader password=secret".to_string(),
            "s3://bucket/ducklake/data/".to_string(),
            "softprobe".to_string(),
            "tenant_tenant_123".to_string(),
        );

        let material = DuckLakeConnectionMaterial::from_workspace_scope(&tenant, &scope, &config)
            .expect("connection material");
        assert_eq!(material.gcs_hmac_access_key_id, "AKIATEST");
        assert_eq!(material.gcs_hmac_secret, "secret-test");
        assert_eq!(material.session_token, "session-test-token");

        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");
        std::env::remove_var("AWS_SESSION_TOKEN");
    }

    #[test]
    fn ducklake_connection_material_requires_hmac_for_gcs_path() {
        let _guard = env_lock();
        std::env::remove_var("GCS_HMAC_ACCESS_KEY_ID");
        std::env::remove_var("GCS_HMAC_SECRET");
        std::env::remove_var("GCP_HMAC_ACCESS_KEY_ID");
        std::env::remove_var("GCP_HMAC_SECRET");
        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");

        let mut config = Config::default();
        config.ducklake.metadata_path =
            "host=pg port=5432 dbname=ducklake user=reader password=secret".to_string();

        let tenant = WorkspaceAuth {
            workspace_id: "tenant-123".to_string(),
            bucket_name: "softprobe-tenant-bucket".to_string(),
            dataset_id: "ignored".to_string(),
            agent_id: None,
            agent_name: None,
        };
        let scope = PhysicalScope::new(
            "host=pg port=5432 dbname=ducklake user=reader password=secret".to_string(),
            "gs://bucket/ducklake/data/".to_string(),
            "softprobe".to_string(),
            "tenant_tenant_123".to_string(),
        );

        let err = DuckLakeConnectionMaterial::from_workspace_scope(&tenant, &scope, &config)
            .expect_err("missing hmac should fail");
        assert!(err.contains("GCS_HMAC_ACCESS_KEY_ID") || err.contains("object-store credentials"));
    }

    #[test]
    fn scope_storage_hints_match_warehouse_identity() {
        use crate::workspace::ScopeStorageHints;
        let hints = ScopeStorageHints {
            metadata_schema: "meta_a".into(),
            data_path: "/data/a".into(),
        };
        assert!(hints.matches_warehouse_hints("meta_a", "/data/a"));
        assert!(!hints.matches_warehouse_hints("meta_b", "/data/a"));
        assert!(!hints.matches_warehouse_hints("meta_a", "/data/b"));
    }
}
