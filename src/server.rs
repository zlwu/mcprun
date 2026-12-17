use crate::ansi::{Logger, short_preview};
use crate::config::{
    DEFAULT_ADDR, DEFAULT_INSTRUCTIONS, ServerConfig, format_mcp_endpoint_url,
    is_loopback_listen_addr,
};
use crate::http::{AppState, DEFAULT_SESSION_TTL, SessionStore, serve_connection};
use crate::mcp::McpDispatcher;
use crate::sync::{PollOutcome, ShutdownSignal, WaitGroup, poll_fd_or_wake};
use crate::task::{TaskConfig, TaskManager};
use crate::time::Timestamp;
use std::net::TcpListener;
use std::os::unix::io::AsRawFd;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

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
    let auth_mode = if config.auth_token.is_some() {
        "bearer"
    } else {
        "none"
    };
    if !is_loopback_listen_addr(check_addr) && config.auth_token.is_none() {
        lines.push(format!(
            "{}  {}",
            logger.bold_red("⚠ SECURITY WARNING"),
            logger.red(&format!(
                "non-loopback listen address {check_addr} exposes the server to external network interfaces! Enable Bearer auth via --token / MCPRUN_TOKEN or use {DEFAULT_ADDR}"
            ))
        ));
    }
    let endpoint = format_mcp_endpoint_url(bound_addr, &config.mcp_path);
    lines.push(format!(
        "{}  {}",
        logger.bold_green("● MCP HTTP ready"),
        logger.dim(&format!(
            "name={} · listen={bound_addr} · endpoint={endpoint} · auth={auth_mode} · PID={}",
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
    if config.instructions != DEFAULT_INSTRUCTIONS {
        lines.push(format!(
            "{}  {}",
            logger.cyan("ℹ instructions  "),
            logger.dim(&short_preview(&config.instructions, 120))
        ));
    }
    for (tool, extra) in &config.tool_description_appends {
        lines.push(format!(
            "{}  {}",
            logger.cyan("ℹ tool desc     "),
            logger.dim(&format!("{tool} · {}", short_preview(extra, 120)))
        ));
    }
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
    shutdown: ShutdownSignal,
    logger: Logger,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        while !shutdown.wait_timeout(tick_interval) {
            run_maintenance_tick(&tasks, &sessions, idle_timeout, &shutdown, &logger);
        }
    })
}

fn run_maintenance_tick(
    tasks: &TaskManager,
    sessions: &SessionStore,
    idle_timeout: Option<Duration>,
    shutdown: &ShutdownSignal,
    logger: &Logger,
) {
    sessions.prune(Instant::now());
    tasks.prune(Timestamp::now());
    let Some(limit) = idle_timeout else {
        return;
    };
    let health = tasks.health();
    if health.active_tasks == 0 && tasks.idle_duration() >= limit {
        logger.log(&format!(
            "{} {}",
            logger.yellow("!"),
            logger.yellow(&format!("idle for {limit:?}, shutting down automatically"))
        ));
        shutdown.trigger();
    }
}

/// Binds `config.listen_addr` and runs the MCP HTTP server until `shutdown` triggers.
pub fn bind_and_run(
    config: ServerConfig,
    shutdown: ShutdownSignal,
    maintenance_interval: Duration,
    logger: Logger,
) -> Result<(), String> {
    let listener = TcpListener::bind(config.listen_addr)
        .map_err(|e| format!("listen tcp {}: {e}", config.configured_addr))?;
    run_server_with_listener(config, listener, shutdown, maintenance_interval, logger)
}

/// Runs the MCP HTTP server on an already-bound `TcpListener` until `shutdown` triggers.
pub fn run_server_with_listener(
    config: ServerConfig,
    listener: TcpListener,
    shutdown: ShutdownSignal,
    maintenance_interval: Duration,
    logger: Logger,
) -> Result<(), String> {
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("set_nonblocking listener failed: {e}"))?;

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
    let dispatcher = Arc::new(McpDispatcher::with_options(
        Arc::clone(&tasks),
        config.server_name.clone(),
        config.instructions.clone(),
        &config.tool_description_appends,
    ));

    let state = Arc::new(AppState {
        dispatcher,
        tasks: Arc::clone(&tasks),
        sessions: Arc::clone(&sessions),
        mcp_path: config.mcp_path.clone(),
        auth_token: config.auth_token.clone(),
        shutdown: shutdown.clone(),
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
        shutdown.clone(),
        logger,
    );

    let conns = WaitGroup::new();
    let accept_res = accept_loop(&listener, &state, &shutdown, &conns);
    drop(listener);

    logger.log(&format!(
        "{} {}",
        logger.dim("○"),
        logger.dim("gracefully shutting down MCP HTTP server...")
    ));

    shutdown.trigger();
    let _ = maint_handle.join();
    tasks.cancel_all_active(Duration::from_secs(6));
    conns.wait_timeout(Duration::from_secs(5));
    accept_res
}

fn accept_loop(
    listener: &TcpListener,
    state: &Arc<AppState>,
    shutdown: &ShutdownSignal,
    conns: &WaitGroup,
) -> Result<(), String> {
    loop {
        match poll_fd_or_wake(listener.as_raw_fd(), shutdown.wake_fd(), -1) {
            PollOutcome::Woken => return Ok(()),
            PollOutcome::Ready => accept_pending_connections(listener, state, conns),
            PollOutcome::PeerClosed | PollOutcome::Timeout => {}
            PollOutcome::Error(e) => return Err(format!("http server error: {e}")),
        }
    }
}

fn accept_pending_connections(listener: &TcpListener, state: &Arc<AppState>, conns: &WaitGroup) {
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                let _ = stream.set_nonblocking(false);
                let st = Arc::clone(state);
                let guard = conns.track();
                std::thread::spawn(move || {
                    let _guard = guard;
                    serve_connection(stream, st);
                });
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(_) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ShellCommand;
    use crate::safety::CommandFilter;
    use std::collections::BTreeMap;

    #[test]
    fn test_format_startup_diagnostics_loopback_and_public() {
        let logger = Logger::disabled();
        let make_cfg = |configured_addr: &str, auth_token: Option<&str>| ServerConfig {
            configured_addr: configured_addr.into(),
            listen_addr: "127.0.0.1:8765".parse().unwrap(),
            mcp_path: "/mcp".into(),
            server_name: "mcprun".into(),
            instructions: DEFAULT_INSTRUCTIONS.into(),
            tool_description_appends: BTreeMap::new(),
            auth_token: auth_token.map(str::to_string),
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
            &make_cfg("127.0.0.1:8765", None),
            "127.0.0.1:8765",
            Some("/usr/bin"),
            &logger,
        );
        assert!(!loop_lines.iter().any(|l| l.contains("SECURITY WARNING")));
        assert!(!loop_lines.iter().any(|l| l.contains("ℹ instructions")));
        assert!(!loop_lines.iter().any(|l| l.contains("ℹ tool desc")));
        assert!(loop_lines.iter().any(|l| l.contains("http://127.0.0.1:8765/mcp")));
        assert!(loop_lines.iter().any(|l| l.contains("auth=none")));

        let mut custom_cfg = make_cfg("127.0.0.1:8765", None);
        custom_cfg.instructions = "Host shell.\nAvailable tools: rg, jq.".into();
        custom_cfg.tool_description_appends =
            BTreeMap::from([("run_command".into(), "Extra tools: rg, jq.".into())]);
        let custom_lines =
            format_startup_diagnostics(&custom_cfg, "127.0.0.1:8765", None, &logger);
        assert!(custom_lines.iter().any(|l| {
            l.contains("ℹ instructions  ") && l.contains("Host shell. Available tools: rg, jq.")
        }));
        assert!(custom_lines.iter().any(|l| {
            l.contains("ℹ tool desc     ") && l.contains("run_command · Extra tools: rg, jq.")
        }));

        let pub_lines =
            format_startup_diagnostics(&make_cfg("", None), "0.0.0.0:8765", None, &logger);
        assert!(pub_lines.iter().any(|l| l.contains("SECURITY WARNING")));
        assert!(pub_lines.iter().any(|l| l.contains("http://0.0.0.0:8765/mcp")));
        assert!(pub_lines.iter().any(|l| l.contains("auth=none")));

        let pub_authed_lines = format_startup_diagnostics(
            &make_cfg("0.0.0.0:8765", Some("tok-123")),
            "0.0.0.0:8765",
            None,
            &logger,
        );
        assert!(!pub_authed_lines.iter().any(|l| l.contains("SECURITY WARNING")));
        assert!(pub_authed_lines.iter().any(|l| l.contains("auth=bearer")));
    }
}
