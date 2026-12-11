use clap::Parser;
use mcprun::ansi::Logger;
use mcprun::config::{Cli, ServerConfig};
use mcprun::server::bind_and_run;
use std::process::ExitCode;
use std::time::Duration;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(err) = run().await {
        eprintln!("mcprun error: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> Result<(), String> {
    let config = ServerConfig::from_cli(Cli::parse())?;
    let (shutdown_tx, _) = watch::channel(false);
    let sig_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        wait_for_termination_signal().await;
        let _ = sig_tx.send(true);
    });

    bind_and_run(config, shutdown_tx, Duration::from_secs(30), Logger::stderr()).await
}

async fn wait_signal(kind: SignalKind) {
    if let Ok(mut sig) = signal(kind) {
        let _ = sig.recv().await;
    } else {
        std::future::pending::<()>().await;
    }
}

async fn wait_for_termination_signal() {
    tokio::select! {
        _ = wait_signal(SignalKind::interrupt()) => {}
        _ = wait_signal(SignalKind::terminate()) => {}
    }
}
