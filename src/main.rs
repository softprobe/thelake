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
        // DuckLake writes, maintenance compaction, and readiness probes all run
        // on spawn_blocking. Keep sufficient blocking capacity so long
        // compaction calls cannot queue behind or exhaust ingest tasks.
        let blocking = n.max(64);
        info!("Tokio worker_threads={n} max_blocking_threads={blocking}");
        builder.worker_threads(n);
        builder.max_blocking_threads(blocking);
    }
    let rt = builder.build()?;
    let res = rt.block_on(async_main(config, roles));
    rt.shutdown_timeout(Duration::from_secs(5));
    res
}

fn install_shutdown_signal() -> anyhow::Result<tokio::sync::watch::Receiver<bool>> {
    let (tx, rx) = tokio::sync::watch::channel(false);
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        // Container PID 1 has SIGNAL_UNKILLABLE in Linux and ignores SIGTERM
        // unless the process installs an explicit handler.
        let mut sigterm = signal(SignalKind::terminate())?;
        let mut sigint = signal(SignalKind::interrupt())?;
        tokio::spawn(async move {
            tokio::select! {
                _ = sigterm.recv() => info!("Received SIGTERM, initiating graceful shutdown"),
                _ = sigint.recv() => info!("Received SIGINT, initiating graceful shutdown"),
            }
            let _ = tx.send(true);
        });
    }
    #[cfg(not(unix))]
    {
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                info!("Received Ctrl-C, initiating graceful shutdown");
                let _ = tx.send(true);
            }
        });
    }
    Ok(rx)
}

async fn wait_for_shutdown(mut rx: tokio::sync::watch::Receiver<bool>) {
    if *rx.borrow_and_update() {
        return;
    }
    let _ = rx.changed().await;
}

async fn async_main(config: Arc<Config>, roles: ThelakeRoleSet) -> anyhow::Result<()> {
    let shutdown_rx = install_shutdown_signal()?;
    let control_plane = control_plane_runtime_from_env()?;

    let (app, state) =
        api::create_router_with_roles(config.clone(), Some(control_plane.clone()), &roles).await?;

    // The router construction is the shared-mode startup gate. Do not start
    // maintenance or any secondary storage path until it has completed schema
    // validation, catalog attachment, and filtered-view initialization.
    let maintenance_handle = if roles.has_maintenance() || roles.has_session_summary() {
        let handle =
            softprobe_runtime::compaction::scheduler::start_maintenance_scheduler_for_roles(
                state.workspaces.clone(),
                &roles,
            )
            .await?;
        if handle.is_some() {
            info!("Maintenance scheduler started");
        }
        handle
    } else {
        None
    };
    let session_summary_reducer = if roles.has_session_summary() {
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
    let grpc_handle = if roles.has_ingest()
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
        let grpc_shutdown = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            if let Err(e) = grpc_otlp::run_trace_grpc_server_with_shutdown(
                grpc_addr,
                st,
                wait_for_shutdown(grpc_shutdown),
            )
            .await
            {
                tracing::error!("gRPC server exited: {e}");
            }
        }))
    } else {
        None
    };

    let listen: SocketAddr = std::env::var("SOFTPROBE_LISTEN_ADDR")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], config.server.port)));

    info!("HTTP listening on {listen}");
    let listener = tokio::net::TcpListener::bind(listen).await?;

    // Self-monitoring bootstrap must not postpone customer bind or abort the process.
    let sm_handle = if config.self_monitoring.enabled {
        let sm_state = state.clone();
        let sm_config = config.clone();
        Some(tokio::spawn(async move {
            softprobe_runtime::self_monitoring::bootstrap(sm_state, sm_config).await;
        }))
    } else {
        None
    };

    let http_shutdown = shutdown_rx.clone();
    let mut http_handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(wait_for_shutdown(http_shutdown))
            .await
    });
    let mut grpc_handle = grpc_handle;

    let mut early_http_res = None;
    let mut early_grpc_done = false;
    tokio::select! {
        res = &mut http_handle => {
            early_http_res = Some(res);
        }
        _ = async {
            match grpc_handle.as_mut() {
                Some(handle) => {
                    let _ = handle.await;
                }
                None => std::future::pending::<()>().await,
            }
        } => {
            early_grpc_done = true;
        }
        _ = wait_for_shutdown(shutdown_rx.clone()) => {}
    }

    // Interrupt background DuckDB maintenance, session-summary reduction, and
    // inventory scraping immediately when shutdown starts so they release
    // catalog pools and do not consume the pod termination grace window.
    if let Some(handle) = maintenance_handle {
        handle.abort();
        let _ = handle.await;
    }
    if let Some(handle) = session_summary_reducer {
        handle.abort();
        let _ = handle.await;
    }
    if let Some(handle) = sm_handle {
        handle.abort();
        let _ = handle.await;
    }

    let mut http_opt = if early_http_res.is_none() {
        Some(http_handle)
    } else {
        None
    };
    if early_grpc_done {
        grpc_handle = None;
    }

    let mut drained_http_res = None;
    if http_opt.is_some() || grpc_handle.is_some() {
        let drain = tokio::time::timeout(Duration::from_secs(10), async {
            let http_fut = async {
                if let Some(handle) = http_opt.as_mut() {
                    drained_http_res = Some(handle.await);
                    http_opt = None;
                }
            };
            let grpc_fut = async {
                if let Some(handle) = grpc_handle.as_mut() {
                    let _ = handle.await;
                    grpc_handle = None;
                }
            };
            tokio::join!(http_fut, grpc_fut);
        })
        .await;
        if drain.is_err() {
            tracing::warn!(
                "HTTP or gRPC graceful drain exceeded 10s; aborting remaining connections"
            );
            if let Some(handle) = http_opt {
                handle.abort();
                let _ = handle.await;
            }
            if let Some(handle) = grpc_handle {
                handle.abort();
                let _ = handle.await;
            }
        }
    }

    drop(state);

    if let Some(join_res) = early_http_res.or(drained_http_res) {
        join_res??;
    }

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
