use crate::safety::CommandFilter;
use clap::Parser;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const DEFAULT_ADDR: &str = "127.0.0.1:8765";
pub const DEFAULT_MCP_PATH: &str = "/mcp";
pub const DEFAULT_SERVER_NAME: &str = "mcprun";
pub const DEFAULT_WAIT_SEC: u64 = 10;
pub const MAX_WAIT_SEC: u64 = 15;
pub const DEFAULT_TAIL_LINES: usize = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShellCommand {
    pub bin: String,
    pub flag: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitSec(u64);

impl WaitSec {
    pub fn from_opt(raw: Option<i64>, default: u64) -> Self {
        let clamped = raw.unwrap_or(default as i64).clamp(0, MAX_WAIT_SEC as i64) as u64;
        Self(clamped)
    }

    pub fn as_secs(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TailLines(usize);

impl TailLines {
    pub fn from_opt(raw: Option<usize>) -> Self {
        Self(raw.filter(|&n| n > 0).unwrap_or(DEFAULT_TAIL_LINES))
    }

    pub fn get(self) -> usize {
        self.0
    }
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub configured_addr: String,
    pub listen_addr: SocketAddr,
    pub mcp_path: String,
    pub server_name: String,
    pub shell: ShellCommand,
    pub default_timeout_sec: u64,
    pub max_concurrent: usize,
    pub max_tasks: usize,
    pub task_ttl: Duration,
    pub idle_timeout: Option<Duration>,
    pub filter: CommandFilter,
    pub verbose: bool,
}

impl ServerConfig {
    pub fn from_cli(cli: Cli) -> Result<Self, String> {
        let listen_addr = resolve_listen_addr(&cli.addr)?;
        let mcp_path = normalize_mcp_path(&cli.path);
        let server_name = match cli.name.trim() {
            "" => DEFAULT_SERVER_NAME.to_string(),
            trimmed => trimmed.to_string(),
        };
        let idle_timeout = cli
            .idle_timeout
            .as_deref()
            .map(parse_duration)
            .transpose()?
            .flatten();
        let filter = CommandFilter::new(cli.allow_dangerous, &cli.block_patterns)
            .map_err(|e| format!("invalid --block-pattern regex: {e}"))?;
        let shell = resolve_shell(cli.shell.as_deref());

        Ok(Self {
            configured_addr: cli.addr,
            listen_addr,
            mcp_path,
            server_name,
            shell,
            default_timeout_sec: cli.timeout.max(1),
            max_concurrent: cli.max_concurrent.max(1),
            max_tasks: cli.max_tasks,
            task_ttl: Duration::from_secs(cli.task_ttl),
            idle_timeout,
            filter,
            verbose: cli.verbose,
        })
    }
}

#[derive(Parser, Debug, Clone)]
#[command(
    name = "mcprun",
    version,
    about = "Lightweight MCP Streamable HTTP server for host shell command execution"
)]
pub struct Cli {
    /// HTTP listen address (default 127.0.0.1:8765)
    #[arg(long, default_value = DEFAULT_ADDR, env = "MCPRUN_ADDR")]
    pub addr: String,

    /// MCP HTTP endpoint path (default /mcp)
    #[arg(long, default_value = DEFAULT_MCP_PATH, env = "MCPRUN_PATH")]
    pub path: String,

    /// MCP server name and display title (default mcprun)
    #[arg(long, default_value = DEFAULT_SERVER_NAME, env = "MCPRUN_NAME")]
    pub name: String,

    /// Shell binary override (defaults to /bin/zsh -lc, falling back to /bin/sh -c)
    #[arg(long, env = "MCPRUN_SHELL")]
    pub shell: Option<String>,

    /// Default command execution timeout in seconds
    #[arg(long, default_value_t = 300, env = "MCPRUN_TIMEOUT")]
    pub timeout: u64,

    /// Maximum concurrent running commands
    #[arg(long, default_value_t = 8, env = "MCPRUN_MAX_CONCURRENT")]
    pub max_concurrent: usize,

    /// Maximum terminal tasks retained in memory
    #[arg(long, default_value_t = 200, env = "MCPRUN_MAX_TASKS")]
    pub max_tasks: usize,

    /// Terminal task retention time in seconds
    #[arg(long, default_value_t = 86400, env = "MCPRUN_TASK_TTL")]
    pub task_ttl: u64,

    /// Idle auto-shutdown duration (e.g. 30m, 1h30m, 0 to disable)
    #[arg(long, env = "MCPRUN_IDLE_TIMEOUT")]
    pub idle_timeout: Option<String>,

    /// Disable the built-in dangerous command regex filter
    #[arg(long, default_value_t = false, env = "MCPRUN_ALLOW_DANGEROUS")]
    pub allow_dangerous: bool,

    /// Additional dangerous command regex pattern (repeatable)
    #[arg(long = "block-pattern")]
    pub block_patterns: Vec<String>,

    /// Enable verbose HTTP/RPC/command logging
    #[arg(long, default_value_t = false, env = "MCPRUN_VERBOSE")]
    pub verbose: bool,
}

/// Normalizes the MCP HTTP endpoint path (empty -> `/mcp`, ensures leading `/`).
pub fn normalize_mcp_path(p: &str) -> String {
    let trimmed = p.trim();
    if trimmed.is_empty() {
        return DEFAULT_MCP_PATH.to_string();
    }
    if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

fn unit_to_millis(unit: &str, raw: &str) -> Result<u128, String> {
    match unit {
        "ms" => Ok(1),
        "s" => Ok(1_000),
        "m" => Ok(60_000),
        "h" => Ok(3_600_000),
        "" => Err(format!("invalid duration {raw:?}: missing unit")),
        other => Err(format!("invalid duration {raw:?}: unsupported unit {other:?}")),
    }
}

fn parse_duration_token(s: &str, start: usize, raw: &str) -> Result<(u128, usize), String> {
    let bytes = s.as_bytes();
    let mut idx = start;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    if idx == start {
        return Err(format!("invalid duration {raw:?}: expected number"));
    }
    let val: u128 = s[start..idx]
        .parse()
        .map_err(|e| format!("invalid duration {raw:?}: {e}"))?;

    let unit_start = idx;
    while idx < bytes.len() && bytes[idx].is_ascii_alphabetic() {
        idx += 1;
    }
    let mult_ms = unit_to_millis(&s[unit_start..idx], raw)?;
    let token_ms = val
        .checked_mul(mult_ms)
        .ok_or_else(|| format!("duration overflow: {raw:?}"))?;
    Ok((token_ms, idx))
}

/// Parses a Go-style duration string (`0`, plain seconds `"30"`, or combined `ms`/`s`/`m`/`h` units).
pub fn parse_duration(raw: &str) -> Result<Option<Duration>, String> {
    let s = raw.trim();
    if s.is_empty() || s == "0" {
        return Ok(None);
    }
    if let Ok(secs) = s.parse::<u64>() {
        return Ok((secs > 0).then(|| Duration::from_secs(secs)));
    }

    let mut idx = 0usize;
    let mut total_ms: u128 = 0;
    while idx < s.len() {
        let (token_ms, next_idx) = parse_duration_token(s, idx, raw)?;
        total_ms = total_ms
            .checked_add(token_ms)
            .ok_or_else(|| format!("duration overflow: {raw:?}"))?;
        idx = next_idx;
    }

    if total_ms == 0 {
        return Ok(None);
    }
    let ms_u64 = u64::try_from(total_ms).map_err(|_| format!("duration too large: {raw:?}"))?;
    Ok(Some(Duration::from_millis(ms_u64)))
}

/// Splits `host:port` (including bracketed IPv6 `[::1]:8765` or `:8765`).
pub fn split_host_port(addr: &str) -> Result<(&str, &str), String> {
    let s = addr.trim();
    if s.is_empty() {
        return Err("empty listen address".to_string());
    }
    if let Some(rest) = s.strip_prefix('[') {
        let end_bracket = rest
            .find(']')
            .ok_or_else(|| format!("invalid IPv6 listen address {addr:?}"))?;
        let host = &rest[..end_bracket];
        let port = rest[end_bracket + 1..]
            .strip_prefix(':')
            .ok_or_else(|| format!("missing port in listen address {addr:?}"))?;
        validate_port(port, addr)?;
        return Ok((host, port));
    }
    let colon = s
        .rfind(':')
        .ok_or_else(|| format!("missing port in listen address {addr:?}"))?;
    let host = &s[..colon];
    let port = &s[colon + 1..];
    if host.contains(':') {
        return Err(format!("unbracketed IPv6 listen address {addr:?}"));
    }
    validate_port(port, addr)?;
    Ok((host, port))
}

fn validate_port(port: &str, full_addr: &str) -> Result<u16, String> {
    if port.is_empty() {
        return Err(format!("empty port in listen address {full_addr:?}"));
    }
    port.parse::<u16>()
        .map_err(|e| format!("invalid port in listen address {full_addr:?}: {e}"))
}

/// Resolves a listen address string to a `SocketAddr`. Supports `:8765` as `0.0.0.0:8765`.
pub fn resolve_listen_addr(addr: &str) -> Result<SocketAddr, String> {
    let (host, port) = split_host_port(addr)?;
    let port_num: u16 = port
        .parse()
        .map_err(|e| format!("invalid port in {addr:?}: {e}"))?;
    if host.is_empty() {
        return Ok(SocketAddr::from(([0, 0, 0, 0], port_num)));
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port_num));
    }
    let lookup = format!("{host}:{port_num}");
    lookup
        .to_socket_addrs()
        .map_err(|e| format!("invalid listen address {addr:?}: {e}"))?
        .next()
        .ok_or_else(|| format!("could not resolve listen address {addr:?}"))
}

/// Returns true only if `addr` explicitly targets a local loopback interface
/// (`127.0.0.0/8`, `::1`, or `localhost`). Empty host (`:8765`), `0.0.0.0`, `::`, and LAN IPs return false.
pub fn is_loopback_listen_addr(addr: &str) -> bool {
    let Ok((host, _)) = split_host_port(addr) else {
        return false;
    };
    let host = host.trim();
    if host.is_empty() {
        return false;
    }
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Formats the full HTTP MCP endpoint URL for startup diagnostics.
pub fn format_mcp_endpoint_url(listen_addr: &str, mcp_path: &str) -> String {
    let path = normalize_mcp_path(mcp_path);
    match split_host_port(listen_addr) {
        Ok((host, port)) => {
            let h = if host.is_empty() { "0.0.0.0" } else { host };
            if h.contains(':') {
                format!("http://[{h}]:{port}{path}")
            } else {
                format!("http://{h}:{port}{path}")
            }
        }
        Err(_) => format!("http://{listen_addr}{path}"),
    }
}

/// Chooses `-lc` for zsh/bash and `-c` for POSIX sh or other shells.
pub fn shell_flag_for(shell_path: &str) -> &'static str {
    let base = Path::new(shell_path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(shell_path)
        .to_ascii_lowercase();
    if base.ends_with("zsh") || base.ends_with("bash") {
        "-lc"
    } else {
        "-c"
    }
}

/// Resolves the shell binary and its command-execution flag.
pub fn resolve_shell(override_shell: Option<&str>) -> ShellCommand {
    if let Some(raw) = override_shell.map(str::trim).filter(|s| !s.is_empty()) {
        return ShellCommand {
            bin: raw.to_string(),
            flag: shell_flag_for(raw).to_string(),
        };
    }
    let default_bin = if Path::new("/bin/zsh").exists() {
        "/bin/zsh"
    } else {
        "/bin/sh"
    };
    ShellCommand {
        bin: default_bin.to_string(),
        flag: shell_flag_for(default_bin).to_string(),
    }
}

static ID_FALLBACK_SEQ: AtomicU64 = AtomicU64::new(1);

/// Generates a random hex ID formatted as `{prefix}-{16 hex chars}`.
pub fn generate_id(prefix: &str) -> String {
    let mut buf = [0u8; 8];
    if !read_urandom(&mut buf) {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let seq = ID_FALLBACK_SEQ.fetch_add(1, Ordering::Relaxed);
        let mixed = nanos ^ seq.rotate_left(17) ^ 0x9e37_79b9_7f4a_7c15;
        buf = mixed.to_be_bytes();
    }
    let mut hex = String::with_capacity(prefix.len() + 1 + 16);
    hex.push_str(prefix);
    hex.push('-');
    for b in buf {
        use std::fmt::Write;
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

fn read_urandom(buf: &mut [u8]) -> bool {
    use std::io::Read;
    let Ok(mut f) = std::fs::File::open("/dev/urandom") else {
        return false;
    };
    f.read_exact(buf).is_ok()
}

/// Waits until a `watch::Receiver<bool>` becomes `true`, dropping the non-`Send` borrow immediately.
pub async fn wait_watch_true(rx: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = rx.wait_for(|&v| v).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wait_sec_and_tail_lines() {
        assert_eq!(WaitSec::from_opt(None, 10).as_secs(), 10);
        assert_eq!(WaitSec::from_opt(Some(-5), 10).as_secs(), 0);
        assert_eq!(WaitSec::from_opt(Some(99), 10).as_secs(), 15);
        assert_eq!(WaitSec::from_opt(Some(3), 10).as_secs(), 3);

        assert_eq!(TailLines::from_opt(None).get(), 100);
        assert_eq!(TailLines::from_opt(Some(0)).get(), 100);
        assert_eq!(TailLines::from_opt(Some(25)).get(), 25);
    }

    #[test]
    fn test_normalize_mcp_path() {
        assert_eq!(normalize_mcp_path(""), "/mcp");
        assert_eq!(normalize_mcp_path("  "), "/mcp");
        assert_eq!(normalize_mcp_path("mcp"), "/mcp");
        assert_eq!(normalize_mcp_path("/v1/mcp"), "/v1/mcp");
        assert_eq!(normalize_mcp_path("custom/mcp"), "/custom/mcp");
    }

    #[test]
    fn test_parse_duration() {
        assert_eq!(parse_duration("0").unwrap(), None);
        assert_eq!(parse_duration("0s").unwrap(), None);
        assert_eq!(parse_duration("").unwrap(), None);
        assert_eq!(parse_duration("30").unwrap(), Some(Duration::from_secs(30)));
        assert_eq!(parse_duration("30m").unwrap(), Some(Duration::from_secs(1800)));
        assert_eq!(
            parse_duration("1h30m15s").unwrap(),
            Some(Duration::from_secs(5415))
        );
        assert_eq!(
            parse_duration("500ms").unwrap(),
            Some(Duration::from_millis(500))
        );
        assert!(parse_duration("abc").is_err());
        assert!(parse_duration("10").is_ok());
        assert!(parse_duration("10x").is_err());
        assert!(parse_duration("10m5").is_err());
        assert!(parse_duration("99999999999999999999999999999999999h").is_err());
    }

    #[test]
    fn test_resolve_listen_addr() {
        assert_eq!(
            resolve_listen_addr(":8765").unwrap(),
            SocketAddr::from(([0, 0, 0, 0], 8765))
        );
        assert_eq!(
            resolve_listen_addr("127.0.0.1:0").unwrap(),
            SocketAddr::from(([127, 0, 0, 1], 0))
        );
        assert_eq!(
            resolve_listen_addr("[::1]:8765").unwrap(),
            "[::1]:8765".parse().unwrap()
        );
        assert!(resolve_listen_addr("localhost:8765").is_ok());
        assert!(resolve_listen_addr("bad-addr").is_err());
        assert!(resolve_listen_addr("::1:8765").is_err());
        assert!(resolve_listen_addr("127.0.0.1:").is_err());
    }

    #[test]
    fn test_is_loopback_listen_addr() {
        for addr in [
            "127.0.0.1:8765",
            "127.0.0.2:8765",
            "localhost:8765",
            "LOCALHOST:8765",
            "[::1]:8765",
        ] {
            assert!(is_loopback_listen_addr(addr), "expected {addr} to be loopback");
        }
        for addr in [
            "0.0.0.0:8765",
            ":8765",
            "[::]:8765",
            "198.51.100.10:8765",
            "lan-host:8765",
            "not-a-host-port",
        ] {
            assert!(
                !is_loopback_listen_addr(addr),
                "expected {addr} to be non-loopback"
            );
        }
    }

    #[test]
    fn test_format_endpoint_url() {
        assert_eq!(
            format_mcp_endpoint_url("127.0.0.1:8765", "/mcp"),
            "http://127.0.0.1:8765/mcp"
        );
        assert_eq!(
            format_mcp_endpoint_url(":8765", "custom"),
            "http://0.0.0.0:8765/custom"
        );
        assert_eq!(
            format_mcp_endpoint_url("[::1]:8765", "/mcp"),
            "http://[::1]:8765/mcp"
        );
    }

    #[test]
    fn test_resolve_shell_and_server_config() {
        assert_eq!(shell_flag_for("/bin/zsh"), "-lc");
        assert_eq!(shell_flag_for("/usr/local/bin/bash"), "-lc");
        assert_eq!(shell_flag_for("/bin/sh"), "-c");

        assert_eq!(
            resolve_shell(Some("/bin/bash")),
            ShellCommand {
                bin: "/bin/bash".into(),
                flag: "-lc".into()
            }
        );
        assert_eq!(
            resolve_shell(Some("/bin/sh")),
            ShellCommand {
                bin: "/bin/sh".into(),
                flag: "-c".into()
            }
        );
        let default_sh = resolve_shell(Some("   "));
        assert!(!default_sh.bin.is_empty());

        let cli = Cli::parse_from(["mcprun", "--path", "api", "--name", "  ", "--idle-timeout", "5m"]);
        let cfg = ServerConfig::from_cli(cli).unwrap();
        assert_eq!(cfg.mcp_path, "/api");
        assert_eq!(cfg.server_name, DEFAULT_SERVER_NAME);
        assert_eq!(cfg.idle_timeout, Some(Duration::from_secs(300)));

        let bad_cli = Cli::parse_from(["mcprun", "--block-pattern", "["]);
        assert!(ServerConfig::from_cli(bad_cli).is_err());
    }

    #[test]
    fn test_generate_id() {
        let a = generate_id("task");
        let b = generate_id("task");
        assert!(a.starts_with("task-"));
        assert_eq!(a.len(), 5 + 16);
        assert_ne!(a, b);
    }
}
