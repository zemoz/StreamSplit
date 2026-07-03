//! Binary entry point: parse args, load config, start the ingest server, the
//! bitrate sampler and the dashboard. Relay logic lives in the library crate.

use anyhow::{Context, Result};
use clap::Parser;
use std::path::PathBuf;
use std::time::Duration;
use streamsplit::config::Config;
use streamsplit::engine::Engine;
use streamsplit::{ingest, web};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "streamsplit",
    version,
    about = "Single-user RTMP relay: go live once, stream everywhere."
)]
struct Cli {
    /// Path to the TOML config file (created on first run).
    #[arg(short, long, default_value = "streamsplit.toml")]
    config: PathBuf,

    /// Override the dashboard port.
    #[arg(long)]
    port: Option<u16>,

    /// Serve the dashboard over plain HTTP (e.g. behind a TLS reverse proxy).
    #[arg(long)]
    no_tls: bool,

    /// Reset the config to first-run defaults (new random ingest key, no
    /// password, no outputs), backing up any existing file, then exit without
    /// starting the relay.
    #[arg(long)]
    restore_defaults: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,streamsplit=info")),
        )
        .init();

    let cli = Cli::parse();

    // One-shot reset: rewrite config with defaults and exit before anything starts.
    if cli.restore_defaults {
        let backup = Config::restore_defaults(&cli.config)
            .with_context(|| format!("restoring defaults for {}", cli.config.display()))?;
        if let Some(backup) = backup {
            println!("Backed up existing config to {}", backup.display());
        }
        println!(
            "Wrote fresh default config to {} (new ingest key, no password, no outputs).",
            cli.config.display()
        );
        return Ok(());
    }

    let mut config = Config::load_or_init(&cli.config)
        .with_context(|| format!("loading config {}", cli.config.display()))?;
    if let Some(p) = cli.port {
        config.server.port = p;
    }
    if cli.no_tls {
        config.server.tls = false;
    }

    let config_dir = cli
        .config
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));

    let engine = Engine::new(config, cli.config.clone());

    let (ingest_bind, ingest_port, dash_port, dash_tls) = engine.with_config(|c| {
        (
            c.ingest.bind.clone(),
            c.ingest.port,
            c.server.port,
            c.server.tls,
        )
    });

    tracing::info!("StreamSplit starting");
    tracing::info!(
        "ingest:   rtmp://<this-host>:{}/{}  (stream key = ingest key from streamsplit.toml)",
        ingest_port,
        engine.with_config(|c| c.ingest.app.clone())
    );
    tracing::info!("ingest key: configured (see streamsplit.toml or the dashboard)");
    tracing::info!(
        "dashboard: {}://<this-host>:{}",
        if dash_tls { "https" } else { "http" },
        dash_port
    );
    // No password yet: mint a one-time setup token that `POST /api/setup`
    // requires, so a stranger can't claim admin first. Fresh on each restart.
    let setup_token = if !engine.has_password() {
        let token = streamsplit::config::random_token(6);
        tracing::warn!("no admin password set yet; open the dashboard to create one");
        tracing::warn!("one-time setup token (required by POST /api/setup): {token}");
        Some(token)
    } else {
        None
    };

    {
        let engine = engine.clone();
        tokio::spawn(async move {
            if let Err(e) = ingest::serve(engine, &ingest_bind, ingest_port).await {
                tracing::error!("ingest server stopped: {e:#}");
            }
        });
    }

    // Per-second bitrate sampler for the dashboard.
    {
        let engine = engine.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            loop {
                tick.tick().await;
                engine.sample_bitrates(1.0);
            }
        });
    }

    web::serve(engine, config_dir, setup_token)
        .await
        .context("dashboard server")?;
    Ok(())
}
