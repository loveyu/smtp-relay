use std::env;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use tokio::net::TcpListener;
use tokio::sync::{watch, Notify};
use tracing_subscriber::EnvFilter;

use smtp_relay::config::Config;
use smtp_relay::{forwarder, health, smtp, spool};

#[tokio::main]
async fn main() -> Result<()> {
    init_logging();

    let config_path = parse_cli_args()?;
    let cfg = Arc::new(Config::load(config_path.as_deref())?);
    let spool = spool::Spool::init(&cfg.spool.dir).await?;

    let smtp_listener = TcpListener::bind(&cfg.smtp.listen_addr)
        .await
        .with_context(|| format!("failed to bind SMTP address {}", cfg.smtp.listen_addr))?;

    let health_listener = match &cfg.health {
        Some(h) if !h.listen_addr.trim().is_empty() => Some(
            TcpListener::bind(&h.listen_addr)
                .await
                .with_context(|| format!("failed to bind health address {}", h.listen_addr))?,
        ),
        _ => None,
    };

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        node = %cfg.node,
        smtp_addr = %cfg.smtp.listen_addr,
        spool_dir = %cfg.spool.dir.display(),
        auth_required = cfg.smtp.auth_required,
        workers = cfg.spool.workers,
        "smtp-relay started"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let wake_workers = Arc::new(Notify::new());

    let smtp_task = tokio::spawn(smtp::serve(
        smtp_listener,
        cfg.clone(),
        spool.clone(),
        wake_workers.clone(),
        shutdown_rx.clone(),
    ));

    let forwarder_task = tokio::spawn(forwarder::run_workers(
        cfg.clone(),
        spool.clone(),
        wake_workers.clone(),
        shutdown_rx.clone(),
    ));

    let health_task = health_listener.map(|listener| {
        tracing::info!(health_addr = %listener.local_addr().unwrap(), "health endpoint enabled");
        tokio::spawn(health::serve(
            listener,
            cfg.clone(),
            spool.clone(),
            shutdown_rx.clone(),
        ))
    });

    wait_for_shutdown_signal().await;
    tracing::info!("shutdown signal received, draining tasks");
    let _ = shutdown_tx.send(true);
    wake_workers.notify_waiters();

    let _ = smtp_task.await;
    let _ = forwarder_task.await;
    if let Some(task) = health_task {
        let _ = task.await;
    }

    tracing::info!("smtp-relay stopped cleanly");
    Ok(())
}

fn init_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();
}

fn parse_cli_args() -> Result<Option<PathBuf>> {
    let mut args = env::args().skip(1);
    let mut config_path = None;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-c" | "--config" => {
                let value = args
                    .next()
                    .context("missing path argument after -c/--config")?;
                config_path = Some(PathBuf::from(value));
            }
            "-V" | "--version" => {
                println!("smtp-relay {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "-h" | "--help" => {
                print_help();
                std::process::exit(0);
            }
            other => bail!("unknown argument: {other} (use --help for usage)"),
        }
    }

    Ok(config_path)
}

fn print_help() {
    println!(
        "smtp-relay {}\n\
         Lightweight async SMTP-to-HTTP relay with durable file spooling.\n\n\
         USAGE:\n\
         \tsmtp-relay [--config <PATH>]\n\n\
         OPTIONS:\n\
         \t-c, --config <PATH>   Path to YAML config file (optional if configured via env)\n\
         \t-V, --version         Print version information\n\
         \t-h, --help            Print help\n\n\
         ENVIRONMENT:\n\
         \tSMTP_RELAY_CONFIG     Default YAML config path when --config is omitted\n\
         \tRUST_LOG              Log level filter (default: info)",
        env!("CARGO_PKG_VERSION")
    );
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
