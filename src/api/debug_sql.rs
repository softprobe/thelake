use crate::api::AppState;
use crate::authn::WorkspaceAuth;
use crate::workspace_scope::{SharedScopeError, SharedScopeErrorCode};
use axum::extract::Extension;
use axum::{extract::State, http::StatusCode, Json};
use serde::{Deserialize, Serialize};
use tracing::warn;

/// Shared-scope raw SQL is a client request the server refuses. Engine and
/// storage failures stay server errors.
fn sql_failure_status(err: &anyhow::Error) -> StatusCode {
    let raw_sql_forbidden = err.chain().any(|cause| {
        cause
            .downcast_ref::<SharedScopeError>()
            .is_some_and(|error| error.code() == SharedScopeErrorCode::RawSqlForbidden)
    });
    if raw_sql_forbidden {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SqlQueryRequest {
    pub sql: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SqlQueryResponse {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub row_count: usize,
}

/// Execute a raw SQL query via DuckDB and return results as JSON.
/// Internal/debug surface only; AI agents use local DuckDB setup material from
/// `GET /v1/data/ducklake-connection` instead of this runtime SQL endpoint.
pub async fn execute_sql(
    State(state): State<AppState>,
    auth: Option<Extension<WorkspaceAuth>>,
    Json(request): Json<SqlQueryRequest>,
) -> Result<Json<SqlQueryResponse>, (StatusCode, Json<serde_json::Value>)> {
    if request.sql.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "SQL query cannot be empty"
            })),
        ));
    }

    match state
        .execute_workspace_scoped_sql(auth.as_ref().map(|e| &e.0), &request.sql)
        .await
    {
        Ok(result) => Ok(Json(SqlQueryResponse {
            columns: result.columns,
            rows: result.rows,
            row_count: result.row_count,
        })),
        Err(err) => {
            warn!("SQL query execution failed: {}", err);
            Err((
                sql_failure_status(&err),
                Json(serde_json::json!({
                    "error": format!("Query execution failed: {}", err)
                })),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::sql_failure_status;
    use crate::workspace_scope::{SharedScopeError, SharedScopeErrorCode};
    use axum::http::StatusCode;

    #[test]
    fn shared_scope_raw_sql_is_forbidden() {
        let err = anyhow::Error::from(SharedScopeError::new(
            SharedScopeErrorCode::RawSqlForbidden,
            "raw SQL is disabled for shared workspace scope; use a typed query API",
        ))
        .context("execute workspace sql");
        assert_eq!(sql_failure_status(&err), StatusCode::FORBIDDEN);
    }

    #[test]
    fn other_sql_failures_stay_server_errors() {
        let syntax = anyhow::anyhow!("Binder Error: syntax");
        assert_eq!(
            sql_failure_status(&syntax),
            StatusCode::INTERNAL_SERVER_ERROR
        );

        let schema = anyhow::Error::from(SharedScopeError::new(
            SharedScopeErrorCode::SchemaIncompatible,
            "shared workspace table traces has no ownership column",
        ));
        assert_eq!(
            sql_failure_status(&schema),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
}
