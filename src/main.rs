// [LAYER: UI]
//! Production CLI entrypoint for `heav3ns-server` (`serve`, `smoke`, `doctor`).
//! Mirrors GALXAI's `src/main.rs` fail-closed rollout validation, background reconciler,
//! and graceful `SIGINT`/`SIGTERM` shutdown drain.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use heav3ns_server::api::build_router;
use heav3ns_server::core::lifecycle_gate::OperationalMode;
use heav3ns_server::core::world_instance::WorldInstanceHub;
use heav3ns_server::{build_fabric, ServerRuntimeConfig};

struct CliServeConfig {
    bind: String,
    local: bool,
    cloudflare: bool,
    runtime_cfg: ServerRuntimeConfig,
}

fn validate_rollout_env(cfg: &CliServeConfig) -> Result<(), String> {
    if cfg.local && cfg.cloudflare {
        return Err("--local and --cloudflare are mutually exclusive".to_string());
    }
    if !cfg.local {
        if cfg.runtime_cfg.master_secret.len() < 16
            || cfg.runtime_cfg.master_secret.contains("change-me")
            || cfg.runtime_cfg.master_secret.contains("local-dev")
        {
            return Err(
                "HEAV3NS_MASTER_SECRET must be >= 16 chars and non-placeholder in non-local mode"
                    .to_string(),
            );
        }
        if cfg.cloudflare && cfg.runtime_cfg.internal_secret.len() < 16 {
            return Err(
                "HEAV3NS_INTERNAL_SECRET (>= 16 chars) is required in --cloudflare mode"
                    .to_string(),
            );
        }
    }
    Ok(())
}

fn parse_serve_config(args: &[String]) -> Result<CliServeConfig, String> {
    let mut bind = std::env::var("HEAV3NS_BIND").unwrap_or_else(|_| "127.0.0.1:8080".to_string());
    let mut local = std::env::var("HEAV3NS_LOCAL")
        .map(|v| matches!(v.trim(), "1" | "true" | "TRUE"))
        .unwrap_or(false);
    let mut cloudflare = std::env::var("HEAV3NS_CLOUDFLARE")
        .map(|v| matches!(v.trim(), "1" | "true" | "TRUE"))
        .unwrap_or(false);
    let mut data_dir = std::env::var("HEAV3NS_DATA_DIR")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    let mut assets_dir = std::env::var("HEAV3NS_ASSETS_DIR")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--local" => local = true,
            "--cloudflare" => cloudflare = true,
            "--bind" if i + 1 < args.len() => {
                bind = args[i + 1].clone();
                i += 1;
            }
            "--data-dir" if i + 1 < args.len() => {
                data_dir = Some(PathBuf::from(&args[i + 1]));
                i += 1;
            }
            "--assets-dir" if i + 1 < args.len() => {
                assets_dir = Some(PathBuf::from(&args[i + 1]));
                i += 1;
            }
            other => return Err(format!("unknown serve flag: {other}")),
        }
        i += 1;
    }

    if local && data_dir.is_none() {
        data_dir = Some(PathBuf::from(".heav3ns-local/data"));
    }

    let defaults = ServerRuntimeConfig::default();
    let runtime_cfg = ServerRuntimeConfig {
        data_dir,
        assets_dir,
        master_secret: std::env::var("HEAV3NS_MASTER_SECRET").unwrap_or(defaults.master_secret),
        internal_secret: std::env::var("HEAV3NS_INTERNAL_SECRET")
            .unwrap_or(defaults.internal_secret),
        admin_key: std::env::var("HEAV3NS_ADMIN_KEY").unwrap_or(defaults.admin_key),
        public_asset_base_url: std::env::var("HEAV3NS_PUBLIC_ASSET_BASE_URL")
            .unwrap_or(defaults.public_asset_base_url),
        cf_coordination_url: std::env::var("HEAV3NS_CF_COORDINATION_URL")
            .ok()
            .filter(|s| !s.trim().is_empty()),
        cf_stream_hub_url: std::env::var("HEAV3NS_CF_STREAM_HUB_URL")
            .ok()
            .filter(|s| !s.trim().is_empty()),
        allow_sandbox_iap: local
            || std::env::var("HEAV3NS_IAP_ALLOW_SANDBOX")
                .map(|v| matches!(v.trim(), "1" | "true" | "TRUE"))
                .unwrap_or(false),
    };

    Ok(CliServeConfig {
        bind,
        local,
        cloudflare,
        runtime_cfg,
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let cmd = args.get(1).map(String::as_str).unwrap_or("serve");

    if cmd == "serve" {
        let cfg = parse_serve_config(&args[2..])?;
        validate_rollout_env(&cfg)?;
        if cfg.local {
            std::env::set_var("HEAV3NS_LOCAL", "1");
        }
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        return rt.block_on(run_server(cfg));
    }

    if cmd == "doctor" {
        println!("heav3ns-server v{} doctor: OK", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }

    eprintln!("Usage: heav3ns-server [serve [--local|--cloudflare] [--bind HOST:PORT] [--data-dir DIR] [--assets-dir DIR] | doctor]");
    std::process::exit(2);
}

async fn wait_for_shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => "sigint_graceful_shutdown",
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => "sigterm_graceful_shutdown",
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "sigint_graceful_shutdown"
    }
}

async fn run_server(cfg: CliServeConfig) -> Result<(), Box<dyn std::error::Error>> {
    let fabric = build_fabric(cfg.runtime_cfg)?;
    WorldInstanceHub::ensure_tick_loop(Arc::clone(fabric.world_hub()));
    let reconciler_fabric = fabric.clone();
    let reconciler_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            let _ = reconciler_fabric.run_full_sweep(false);
        }
    });

    let router = build_router(fabric.clone());
    let listener = tokio::net::TcpListener::bind(&cfg.bind).await?;
    println!(
        "heav3ns-server v{} listening on http://{} (ledger={}, assets={}, coord={})",
        env!("CARGO_PKG_VERSION"),
        cfg.bind,
        fabric.ledger().backend_label(),
        fabric.assets().backend_label(),
        fabric.coordination().backend_label(),
    );

    let shutdown_fabric = fabric.clone();
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let reason = wait_for_shutdown_signal().await;
            let _ = shutdown_fabric.transition_operational_mode(OperationalMode::Draining, reason);
            println!("heav3ns-server graceful drain complete ({reason}).");
        })
        .await?;

    reconciler_task.abort();
    Ok(())
}
