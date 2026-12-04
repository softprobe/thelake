#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use axum::extract::DefaultBodyLimit;
use axum::middleware::from_fn_with_state;
use clap::Parser;
use softprobe_runtime::api::auth::runtime_auth_middleware;
use softprobe_runtime::api::{self, ControlPlaneRuntime};
use softprobe_runtime::authn::Resolver;
use softprobe_runtime::config::Config;
use softprobe_runtime::grpc_otlp;
use softprobe_runtime::roles::ThelakeRoleSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceBuilder;
use tower_http::{cors::CorsLayer, decompression::RequestDecompressionLayer, trace::TraceLayer};
use tracing::{info, Level};
use tracing_subscriber::FmtSubscriber;

#[derive(Parser, Debug)]
#[command(name = "thelake", version)]
struct Cli {
    /// Comma-separated runtime roles (`all`, `api`, `worker`, `ingest`, `query`, `session-summary`, `maintenance`).
    #[arg(long)]
    roles: Option<String>,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::DEBUG)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "softprobe_runtime=info,tower_http=info".into()),
        )
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    info!("Starting thelake v{}", env!("CARGO_PKG_VERSION"));

    let mut config = Config::load()?;
    if let Some(raw_roles) = cli.roles {
        let trimmed = raw_roles.trim();
        if !trimmed.is_empty() {
            config.server.roles = Some(trimmed.to_string());
        }
    }
    let roles = config.resolved_roles()?;
    let config = Arc::new(config);
    info!("Configuration loaded (roles={roles})");

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if let Some(n) = config.server.worker_threads {
        let n = n.max(1);
        // Blocking pool must be >1: inventory/export and DuckLake writes all use
        // spawn_blocking. With max_blocking_threads=1, a long inventory attach
        // deadlocks OTLP ingest (idle CPU, collector timeouts).
        let blocking = n.max(4);
        info!("Tokio worker_threads={n} max_blocking_threads={blocking}");
        builder.worker_threads(n);
        builder.max_blocking_threads(blocking);
    }
    let rt = builder.build()?;
    rt.block_on(async_main(config, roles))
}

async fn async_main(config: Arc<Config>, roles: ThelakeRoleSet) -> anyhow::Result<()> {
    let control_plane = control_plane_runtime_from_env()?;

    let (app, state) =
        api::create_router_with_roles(config.clone(), Some(control_plane.clone()), &roles).await?;

    // The router construction is the shared-mode startup gate. Do not start
    // maintenance or any secondary storage path until it has completed schema
    // validation, catalog attachment, and filtered-view initialization.
    if roles.has_maintenance() || roles.has_session_summary() {
        if let Some(_handle) =
            softprobe_runtime::compaction::scheduler::start_maintenance_scheduler_for_roles(
                state.workspaces.clone(),
                &roles,
            )
            .await?
        {
            info!("Maintenance scheduler started");
        }
    }
    let _session_summary_reducer = if roles.has_session_summary() {
        let handle = softprobe_runtime::session_summary::start_session_summary_reducer(
            state.workspaces.clone(),
        )
        .await?;
        info!("Session-summary reducer started");
        Some(handle)
    } else {
        None
    };

    // CorsLayer must be outermost: browsers send OPTIONS preflight without
    // Authorization. If auth wraps CORS, preflight 401s and SPA OTLP never runs;
    // authenticated error responses also lack ACAO and look like opaque CORS failures.
    let app = app
        .layer(from_fn_with_state(state.clone(), runtime_auth_middleware))
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(CorsLayer::permissive())
                .layer(RequestDecompressionLayer::new())
                .layer(DefaultBodyLimit::max(config.server.max_body_size))
                .into_inner(),
        );

    // OTLP/gRPC (4317). Set `SOFTPROBE_GRPC_DISABLE=1` to skip (e.g. port conflicts in tests).
    if roles.has_ingest()
        && !std::env::var("SOFTPROBE_GRPC_DISABLE")
            .map(|v| v == "1")
            .unwrap_or(false)
    {
        let grpc_port: u16 = std::env::var("OTEL_GRPC_PORT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(4317);
        let grpc_addr = SocketAddr::from(([0, 0, 0, 0], grpc_port));
        let st = state.clone();
        tokio::spawn(async move {
            if let Err(e) = grpc_otlp::run_trace_grpc_server(grpc_addr, st).await {
                tracing::error!("gRPC server exited: {e}");
            }
        });
    }

    let listen: SocketAddr = std::env::var("SOFTPROBE_LISTEN_ADDR")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], config.server.port)));

    info!("HTTP listening on {listen}");
    let listener = tokio::net::TcpListener::bind(listen).await?;

    // Self-monitoring bootstrap must not postpone customer bind or abort the process.
    if config.self_monitoring.enabled {
        let sm_state = state.clone();
        let sm_config = config.clone();
        tokio::spawn(async move {
            softprobe_runtime::self_monitoring::bootstrap(sm_state, sm_config).await;
        });
    }

    axum::serve(listener, app).await?;

    Ok(())
}

fn control_plane_runtime_from_env() -> anyhow::Result<ControlPlaneRuntime> {
    let auth_url = match optional_env("SOFTPROBE_AUTH_URL") {
        Some(url) => url,
        None => {
            const DEFAULT_LOCAL_AUTH: &str = "http://127.0.0.1:8091/validate";
            info!(
                "SOFTPROBE_AUTH_URL not set; using default local auth stub {}",
                DEFAULT_LOCAL_AUTH
            );
            DEFAULT_LOCAL_AUTH.to_string()
        }
    };
    let resolver = Resolver::new(auth_url, Duration::from_secs(60));
    Ok(ControlPlaneRuntime { resolver })
}

fn optional_env(name: &str) -> Option<String> {
    let value = std::env::var(name).unwrap_or_default();
    let value = value.trim().to_string();
    if value.is_empty() {
        None
    } else {
        Some(value)
    }
}
