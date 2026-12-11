use crate::ansi::Logger;
use crate::config::{
    DEFAULT_ADDR, ServerConfig, format_mcp_endpoint_url, is_loopback_listen_addr, wait_watch_true,
};
use crate::http::{AppState, DEFAULT_SESSION_TTL, SessionStore, build_router};
use crate::mcp::McpDispatcher;
use crate::task::{TaskConfig, TaskManager};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Builds startup diagnostic lines for logging (pure function for unit testing).
pub fn format_startup_diagnostics(
    config: &ServerConfig,
    bound_addr: &str,
    path_env: Option<&str>,
    logger: &Logger,
) -> Vec<String> {
    let mut lines = Vec::with_capacity(4);
    let check_addr = if config.configured_addr.trim().is_empty() {
        bound_addr
    } else {
        &config.configured_addr
    };
    if !is_loopback_listen_addr(check_addr) {
        lines.push(format!(
            "{}  {}",
            logger.bold_red("⚠ SECURITY WARNING"),
            logger.red(&format!(
                "non-loopback listen address {check_addr} exposes the server to external network interfaces! MCP HTTP has no built-in authentication; confirm the risk or use {DEFAULT_ADDR}"
            ))
        ));
    }
    let endpoint = format_mcp_endpoint_url(bound_addr, &config.mcp_path);
    lines.push(format!(
        "{}  {}",
        logger.bold_green("● MCP HTTP ready"),
        logger.dim(&format!(
            "name={} · listen={bound_addr} · endpoint={endpoint} · PID={}",
            config.server_name,
            std::process::id()
        ))
    ));
    lines.push(format!(
        "{}  {}",
        logger.cyan("ℹ config        "),
        logger.dim(&format!(
            "shell={} {} · dangerous_rules={}",
            config.shell.bin,
            config.shell.flag,
            config.filter.rule_count()
        ))
    ));
    if let Some(p) = path_env {
        lines.push(format!(
            "{}  {}",
            logger.cyan("ℹ env PATH      "),
            logger.dim(p)
        ));
    }
    lines
}

fn spawn_maintenance_loop(
    tasks: Arc<TaskManager>,
    sessions: Arc<SessionStore>,
    idle_timeout: Option<Duration>,
    tick_interval: Duration,
    shutdown_tx: watch::Sender<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
    logger: Logger,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(tick_interval);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = wait_watch_true(&mut shutdown_rx) => break,
                _ = ticker.tick() => {
                    run_maintenance_tick(
                        &tasks,
                        &sessions,
                        idle_timeout,
                        &shutdown_tx,
                        &logger,
                    )
                    .await;
                }
            }
        }
    })
}

async fn run_maintenance_tick(
    tasks: &TaskManager,
    sessions: &SessionStore,
    idle_timeout: Option<Duration>,
    shutdown_tx: &watch::Sender<bool>,
    logger: &Logger,
) {
    sessions.prune(Instant::now());
    tasks.prune(crate::time::Timestamp::now()).await;
    let Some(limit) = idle_timeout else {
        return;
    };
    let health = tasks.health().await;
    if health.active_tasks == 0 && tasks.idle_duration() >= limit {
        logger.log(&format!(
            "{} {}",
            logger.yellow("!"),
            logger.yellow(&format!("idle for {limit:?}, shutting down automatically"))
        ));
        let _ = shutdown_tx.send(true);
    }
}

/// Binds `config.listen_addr` and runs the MCP HTTP server until `shutdown_tx` fires.
pub async fn bind_and_run(
    config: ServerConfig,
    shutdown_tx: watch::Sender<bool>,
    maintenance_interval: Duration,
    logger: Logger,
) -> Result<(), String> {
    let listener = TcpListener::bind(config.listen_addr)
        .await
        .map_err(|e| format!("listen tcp {}: {e}", config.configured_addr))?;
    run_server_with_listener(config, listener, shutdown_tx, maintenance_interval, logger).await
}

/// Runs the MCP HTTP server on an already-bound `TcpListener` until `shutdown_tx` fires.
pub async fn run_server_with_listener(
    config: ServerConfig,
    listener: TcpListener,
    shutdown_tx: watch::Sender<bool>,
    maintenance_interval: Duration,
    logger: Logger,
) -> Result<(), String> {
    let tasks = Arc::new(TaskManager::new(TaskConfig {
        shell: config.shell.clone(),
        default_timeout_sec: config.default_timeout_sec,
        max_concurrent: config.max_concurrent,
        max_tasks: config.max_tasks,
        task_ttl: config.task_ttl,
        filter: config.filter.clone(),
        logger,
        verbose: config.verbose,
    }));
    let sessions = Arc::new(SessionStore::new(DEFAULT_SESSION_TTL));
    let dispatcher = Arc::new(McpDispatcher::new(
        Arc::clone(&tasks),
        config.server_name.clone(),
    ));
    let shutdown_rx = shutdown_tx.subscribe();

    let state = Arc::new(AppState {
        dispatcher,
        tasks: Arc::clone(&tasks),
        sessions: Arc::clone(&sessions),
        mcp_path: config.mcp_path.clone(),
        shutdown_rx: shutdown_rx.clone(),
        logger,
        verbose: config.verbose,
    });

    let bound_addr = listener
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| config.configured_addr.clone());
    let path_env = std::env::var("PATH").ok();
    for line in format_startup_diagnostics(&config, &bound_addr, path_env.as_deref(), &logger) {
        logger.log(&line);
    }

    let maint_handle = spawn_maintenance_loop(
        Arc::clone(&tasks),
        Arc::clone(&sessions),
        config.idle_timeout,
        maintenance_interval,
        shutdown_tx.clone(),
        shutdown_rx.clone(),
        logger,
    );

    let drain_slot: Arc<Mutex<Option<JoinHandle<()>>>> = Arc::new(Mutex::new(None));
    let drain_slot_srv = Arc::clone(&drain_slot);
    let tasks_for_shutdown = Arc::clone(&tasks);
    let mut srv_shutdown_rx = shutdown_rx;

    // Return from with_graceful_shutdown immediately after spawning task cancellation so
    // axum::serve stops accepting new TCP connections right away while active tasks drain.
    let serve_res = axum::serve(listener, build_router(state))
        .with_graceful_shutdown(async move {
            wait_watch_true(&mut srv_shutdown_rx).await;
            logger.log(&format!(
                "{} {}",
                logger.dim("○"),
                logger.dim("gracefully shutting down MCP HTTP server...")
            ));
            let handle = tokio::spawn(async move {
                tasks_for_shutdown
                    .cancel_all_active(Duration::from_secs(6))
                    .await;
            });
            *drain_slot_srv.lock().unwrap() = Some(handle);
        })
        .await;

    let _ = shutdown_tx.send(true);
    let _ = maint_handle.await;

    let drain_handle = drain_slot.lock().unwrap().take();
    match drain_handle {
        Some(h) => {
            let _ = h.await;
        }
        None => {
            tasks.cancel_all_active(Duration::from_secs(6)).await;
        }
    }

    serve_res.map_err(|e| format!("http server error: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ShellCommand;
    use crate::safety::CommandFilter;

    #[test]
    fn test_format_startup_diagnostics_loopback_and_public() {
        let logger = Logger::disabled();
        let make_cfg = |configured_addr: &str| ServerConfig {
            configured_addr: configured_addr.into(),
            listen_addr: "127.0.0.1:8765".parse().unwrap(),
            mcp_path: "/mcp".into(),
            server_name: "mcprun".into(),
            shell: ShellCommand {
                bin: "/bin/zsh".into(),
                flag: "-lc".into(),
            },
            default_timeout_sec: 300,
            max_concurrent: 8,
            max_tasks: 200,
            task_ttl: Duration::from_secs(86400),
            idle_timeout: None,
            filter: CommandFilter::new(false, &[]).unwrap(),
            verbose: false,
        };

        let loop_lines = format_startup_diagnostics(
            &make_cfg("127.0.0.1:8765"),
            "127.0.0.1:8765",
            Some("/usr/bin"),
            &logger,
        );
        assert!(!loop_lines.iter().any(|l| l.contains("SECURITY WARNING")));
        assert!(loop_lines.iter().any(|l| l.contains("http://127.0.0.1:8765/mcp")));

        let pub_lines =
            format_startup_diagnostics(&make_cfg(""), "0.0.0.0:8765", None, &logger);
        assert!(pub_lines.iter().any(|l| l.contains("SECURITY WARNING")));
        assert!(pub_lines.iter().any(|l| l.contains("http://0.0.0.0:8765/mcp")));
    }
}
