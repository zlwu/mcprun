use crate::safety::CommandFilter;
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::path::Path;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const DEFAULT_ADDR: &str = "127.0.0.1:8765";
pub const DEFAULT_MCP_PATH: &str = "/mcp";
pub const DEFAULT_SERVER_NAME: &str = "mcprun";
pub const DEFAULT_INSTRUCTIONS: &str = "Host shell command execution outside the client sandbox.";
pub const KNOWN_TOOL_NAMES: &[&str] = &[
    "run_command",
    "get_task_status",
    "cancel_task",
    "list_tasks",
];
pub const DEFAULT_WAIT_SEC: u64 = 15;
pub const MAX_WAIT_SEC: u64 = 25;
pub const DEFAULT_TAIL_LINES: usize = 100;
pub const DEFAULT_RUN_TAIL_LINES: usize = 60;
pub const DEFAULT_RUN_OUTPUT_MAX_BYTES: usize = 12 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShellCommand {
    pub bin: String,
    pub flag: String,
}

impl ShellCommand {
    /// Returns true if the resolved shell binary is bash.
    pub fn is_bash(&self) -> bool {
        shell_basename(&self.bin).ends_with("bash")
    }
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
        Self::from_opt_or(raw, DEFAULT_TAIL_LINES)
    }

    pub fn from_opt_or(raw: Option<usize>, default: usize) -> Self {
        Self(raw.filter(|&n| n > 0).unwrap_or(default))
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
    pub instructions: String,
    pub tool_description_appends: BTreeMap<String, String>,
    pub auth_token: Option<String>,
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
        let instructions =
            resolve_instructions(cli.instructions.as_deref(), &cli.append_instructions);
        let tool_description_appends =
            parse_tool_description_appends(&cli.append_tool_description)?;
        let auth_token = cli
            .token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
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
            instructions,
            tool_description_appends,
            auth_token,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cli {
    pub addr: String,
    pub path: String,
    pub name: String,
    pub instructions: Option<String>,
    pub append_instructions: Vec<String>,
    pub append_tool_description: Vec<String>,
    pub token: Option<String>,
    pub shell: Option<String>,
    pub timeout: u64,
    pub max_concurrent: usize,
    pub max_tasks: usize,
    pub task_ttl: u64,
    pub idle_timeout: Option<String>,
    pub allow_dangerous: bool,
    pub block_patterns: Vec<String>,
    pub verbose: bool,
}

impl Default for Cli {
    fn default() -> Self {
        Self {
            addr: DEFAULT_ADDR.to_string(),
            path: DEFAULT_MCP_PATH.to_string(),
            name: DEFAULT_SERVER_NAME.to_string(),
            instructions: None,
            append_instructions: Vec::new(),
            append_tool_description: Vec::new(),
            token: None,
            shell: None,
            timeout: 300,
            max_concurrent: 8,
            max_tasks: 200,
            task_ttl: 86_400,
            idle_timeout: None,
            allow_dangerous: false,
            block_patterns: Vec::new(),
            verbose: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum CliAction {
    Run(Cli),
    PrintAndExit(String),
}

type FieldSetter<T> = (&'static str, fn(&mut Cli, T));
type FlagAction = (&'static str, fn(&mut Cli));

impl Cli {
    pub fn parse_env_and_args() -> Result<CliAction, String> {
        Self::parse_with_env(std::env::args().skip(1), |k| std::env::var(k).ok())
    }

    pub fn parse_from_slice(args: &[&str]) -> Result<Self, String> {
        match Self::parse_with_env(args.iter().map(|s| (*s).to_string()), |_| None)? {
            CliAction::Run(cli) => Ok(cli),
            CliAction::PrintAndExit(_) => Err("unexpected help/version flag".to_string()),
        }
    }

    pub fn parse_with_env(
        args: impl IntoIterator<Item = String>,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<CliAction, String> {
        let mut cli = Self::from_env(&env)?;
        let mut iter = args.into_iter();
        while let Some(arg) = iter.next() {
            if let Some(text) = check_info_flag(&arg) {
                return Ok(CliAction::PrintAndExit(text));
            }
            apply_cli_arg(&mut cli, &arg, &mut iter)?;
        }
        Ok(CliAction::Run(cli))
    }

    fn from_env(env: &impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let mut cli = Self::default();
        const STR_ENVS: &[FieldSetter<String>] = &[
            ("MCPRUN_ADDR", |c, v| c.addr = v),
            ("MCPRUN_PATH", |c, v| c.path = v),
            ("MCPRUN_NAME", |c, v| c.name = v),
            ("MCPRUN_INSTRUCTIONS", |c, v| c.instructions = Some(v)),
            ("MCPRUN_APPEND_INSTRUCTIONS", |c, v| c.append_instructions.push(v)),
            ("MCPRUN_APPEND_TOOL_DESCRIPTION", |c, v| c.append_tool_description.push(v)),
            ("MCPRUN_TOKEN", |c, v| c.token = Some(v)),
            ("MCPRUN_SHELL", |c, v| c.shell = Some(v)),
            ("MCPRUN_IDLE_TIMEOUT", |c, v| c.idle_timeout = Some(v)),
        ];
        for &(key, setter) in STR_ENVS {
            if let Some(v) = env_non_empty(env, key) {
                setter(&mut cli, v);
            }
        }
        cli.apply_numeric_env(env)?;
        cli.apply_bool_env(env)?;
        Ok(cli)
    }

    fn apply_numeric_env(&mut self, env: &impl Fn(&str) -> Option<String>) -> Result<(), String> {
        const U64_ENVS: &[FieldSetter<u64>] = &[
            ("MCPRUN_TIMEOUT", |c, v| c.timeout = v),
            ("MCPRUN_TASK_TTL", |c, v| c.task_ttl = v),
        ];
        for &(key, setter) in U64_ENVS {
            if let Some(v) = env_parse_int(env, key)? {
                setter(self, v);
            }
        }
        const USIZE_ENVS: &[FieldSetter<usize>] = &[
            ("MCPRUN_MAX_CONCURRENT", |c, v| c.max_concurrent = v),
            ("MCPRUN_MAX_TASKS", |c, v| c.max_tasks = v),
        ];
        for &(key, setter) in USIZE_ENVS {
            if let Some(v) = env_parse_int(env, key)? {
                setter(self, v);
            }
        }
        Ok(())
    }

    fn apply_bool_env(&mut self, env: &impl Fn(&str) -> Option<String>) -> Result<(), String> {
        const BOOL_ENVS: &[FieldSetter<bool>] = &[
            ("MCPRUN_ALLOW_DANGEROUS", |c, v| c.allow_dangerous = v),
            ("MCPRUN_VERBOSE", |c, v| c.verbose = v),
        ];
        for &(key, setter) in BOOL_ENVS {
            if let Some(v) = env_bool(env, key)? {
                setter(self, v);
            }
        }
        Ok(())
    }
}

fn apply_cli_arg(
    cli: &mut Cli,
    arg: &str,
    iter: &mut impl Iterator<Item = String>,
) -> Result<(), String> {
    if !arg.starts_with('-') || arg == "-" {
        return Err(format!("unexpected positional argument: {arg}"));
    }
    let (flag, inline) = match arg.split_once('=') {
        Some((k, v)) => (k, Some(v)),
        None => (arg, None),
    };
    if apply_string_flag(cli, flag, inline, iter)? || apply_other_flag(cli, flag, inline, iter)? {
        return Ok(());
    }
    Err(format!("unknown argument: {flag}\n\n{}", help_text()))
}

fn check_info_flag(arg: &str) -> Option<String> {
    match arg {
        "-h" | "--help" => Some(help_text().to_string()),
        "-V" | "--version" => Some(version_text()),
        _ => None,
    }
}

fn env_non_empty(env: &impl Fn(&str) -> Option<String>, key: &str) -> Option<String> {
    env(key).filter(|v| !v.is_empty())
}

fn env_parse_int<T: FromStr>(
    env: &impl Fn(&str) -> Option<String>,
    key: &str,
) -> Result<Option<T>, String>
where
    T::Err: std::fmt::Display,
{
    let Some(raw) = env_non_empty(env, key) else {
        return Ok(None);
    };
    raw.parse::<T>()
        .map(Some)
        .map_err(|e| format!("invalid {key}={raw:?}: {e}"))
}

fn env_bool(env: &impl Fn(&str) -> Option<String>, key: &str) -> Result<Option<bool>, String> {
    let Some(raw) = env(key) else {
        return Ok(None);
    };
    let norm = raw.trim().to_ascii_lowercase();
    match norm.as_str() {
        "" | "false" | "0" | "no" | "off" => Ok(Some(false)),
        "true" | "1" | "yes" | "on" => Ok(Some(true)),
        _ => Err(format!("invalid boolean {key}={raw:?}")),
    }
}

fn take_value(
    flag: &str,
    inline: Option<&str>,
    args: &mut impl Iterator<Item = String>,
) -> Result<String, String> {
    match inline {
        Some(v) => Ok(v.to_string()),
        None => args
            .next()
            .ok_or_else(|| format!("missing value for {flag}")),
    }
}

fn parse_int_flag<T: FromStr>(
    flag: &str,
    inline: Option<&str>,
    args: &mut impl Iterator<Item = String>,
) -> Result<T, String>
where
    T::Err: std::fmt::Display,
{
    let raw = take_value(flag, inline, args)?;
    raw.parse::<T>()
        .map_err(|e| format!("invalid value {raw:?} for {flag}: {e}"))
}

fn reject_inline_value(flag: &str, inline: Option<&str>) -> Result<(), String> {
    if inline.is_some() {
        return Err(format!("flag {flag} does not accept a value"));
    }
    Ok(())
}

fn apply_string_flag(
    cli: &mut Cli,
    flag: &str,
    inline: Option<&str>,
    args: &mut impl Iterator<Item = String>,
) -> Result<bool, String> {
    const FLAGS: &[FieldSetter<String>] = &[
        ("--addr", |c, v| c.addr = v),
        ("--path", |c, v| c.path = v),
        ("--name", |c, v| c.name = v),
        ("--instructions", |c, v| c.instructions = Some(v)),
        ("--append-instructions", |c, v| c.append_instructions.push(v)),
        ("--append-tool-description", |c, v| c.append_tool_description.push(v)),
        ("--token", |c, v| c.token = Some(v)),
        ("--shell", |c, v| c.shell = Some(v)),
        ("--idle-timeout", |c, v| c.idle_timeout = Some(v)),
        ("--block-pattern", |c, v| c.block_patterns.push(v)),
    ];
    let Some((_, setter)) = FLAGS.iter().find(|(k, _)| *k == flag) else {
        return Ok(false);
    };
    setter(cli, take_value(flag, inline, args)?);
    Ok(true)
}

fn apply_other_flag(
    cli: &mut Cli,
    flag: &str,
    inline: Option<&str>,
    args: &mut impl Iterator<Item = String>,
) -> Result<bool, String> {
    const U64_FLAGS: &[FieldSetter<u64>] = &[
        ("--timeout", |c, v| c.timeout = v),
        ("--task-ttl", |c, v| c.task_ttl = v),
    ];
    if let Some((_, setter)) = U64_FLAGS.iter().find(|(k, _)| *k == flag) {
        setter(cli, parse_int_flag(flag, inline, args)?);
        return Ok(true);
    }
    const USIZE_FLAGS: &[FieldSetter<usize>] = &[
        ("--max-concurrent", |c, v| c.max_concurrent = v),
        ("--max-tasks", |c, v| c.max_tasks = v),
    ];
    if let Some((_, setter)) = USIZE_FLAGS.iter().find(|(k, _)| *k == flag) {
        setter(cli, parse_int_flag(flag, inline, args)?);
        return Ok(true);
    }
    apply_bool_flag(cli, flag, inline)
}

fn apply_bool_flag(cli: &mut Cli, flag: &str, inline: Option<&str>) -> Result<bool, String> {
    const BOOL_FLAGS: &[FlagAction] = &[
        ("--allow-dangerous", |c| c.allow_dangerous = true),
        ("--verbose", |c| c.verbose = true),
    ];
    let Some((_, setter)) = BOOL_FLAGS.iter().find(|(k, _)| *k == flag) else {
        return Ok(false);
    };
    reject_inline_value(flag, inline)?;
    setter(cli);
    Ok(true)
}

pub fn version_text() -> String {
    format!("mcprun {}\n", env!("CARGO_PKG_VERSION"))
}

pub fn help_text() -> &'static str {
    "Lightweight MCP Streamable HTTP server for host shell command execution\n\n\
Usage: mcprun [OPTIONS]\n\n\
Options:\n\
  --addr <ADDR>            HTTP listen address [env: MCPRUN_ADDR] [default: 127.0.0.1:8765]\n\
  --path <PATH>            MCP HTTP endpoint path [env: MCPRUN_PATH] [default: /mcp]\n\
  --name <NAME>            MCP server name and title [env: MCPRUN_NAME] [default: mcprun]\n\
  --instructions <TEXT>    Override MCP server instructions [env: MCPRUN_INSTRUCTIONS]\n\
  --append-instructions <TEXT>
                         Append to MCP server instructions (repeatable) [env: MCPRUN_APPEND_INSTRUCTIONS]\n\
  --append-tool-description <TOOL=TEXT>
                         Append to a tool description (repeatable) [env: MCPRUN_APPEND_TOOL_DESCRIPTION]\n\
  --token <TOKEN>          Optional Bearer auth token [env: MCPRUN_TOKEN]\n\
  --shell <SHELL>          Shell binary override [env: MCPRUN_SHELL]\n\
  --timeout <SEC>          Default command timeout in seconds [env: MCPRUN_TIMEOUT] [default: 300]\n\
  --max-concurrent <N>     Maximum concurrent commands [env: MCPRUN_MAX_CONCURRENT] [default: 8]\n\
  --max-tasks <N>          Maximum terminal tasks retained [env: MCPRUN_MAX_TASKS] [default: 200]\n\
  --task-ttl <SEC>         Terminal task retention seconds [env: MCPRUN_TASK_TTL] [default: 86400]\n\
  --idle-timeout <DUR>     Idle auto-shutdown duration (e.g. 30m, 0 to disable) [env: MCPRUN_IDLE_TIMEOUT]\n\
  --allow-dangerous        Disable built-in dangerous command filter [env: MCPRUN_ALLOW_DANGEROUS]\n\
  --block-pattern <RE>     Extra dangerous command regex pattern (repeatable)\n\
  --verbose                Enable verbose HTTP/RPC/command logging [env: MCPRUN_VERBOSE]\n\
  -h, --help               Print help\n\
  -V, --version            Print version\n"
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

const DEFAULT_BASH_CANDIDATES: &[&str] = &[
    "/opt/homebrew/bin/bash",
    "/usr/local/bin/bash",
    "/bin/bash",
    "/usr/bin/bash",
];

fn shell_basename(shell_path: &str) -> String {
    Path::new(shell_path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(shell_path)
        .to_ascii_lowercase()
}

/// Chooses `-lc` for zsh/bash and `-c` for POSIX sh or other shells.
pub fn shell_flag_for(shell_path: &str) -> &'static str {
    let base = shell_basename(shell_path);
    if base.ends_with("zsh") || base.ends_with("bash") {
        "-lc"
    } else {
        "-c"
    }
}

/// Resolves the shell binary and its command-execution flag.
pub fn resolve_shell(override_shell: Option<&str>) -> ShellCommand {
    resolve_shell_with(override_shell, |p| p.exists())
}

fn resolve_shell_with<F: Fn(&Path) -> bool>(
    override_shell: Option<&str>,
    exists: F,
) -> ShellCommand {
    if let Some(raw) = override_shell.map(str::trim).filter(|s| !s.is_empty()) {
        return ShellCommand {
            bin: raw.to_string(),
            flag: shell_flag_for(raw).to_string(),
        };
    }
    let default_bin = DEFAULT_BASH_CANDIDATES
        .iter()
        .copied()
        .find(|candidate| exists(Path::new(candidate)))
        .unwrap_or("/bin/sh");
    ShellCommand {
        bin: default_bin.to_string(),
        flag: shell_flag_for(default_bin).to_string(),
    }
}

/// Trims and joins non-empty appended snippets with newlines, returning `None` if all are empty.
pub fn resolve_appended_text(appends: &[String]) -> Option<String> {
    let mut out = String::new();
    for extra in appends {
        let trimmed = extra.trim();
        if !trimmed.is_empty() {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(trimmed);
        }
    }
    (!out.is_empty()).then_some(out)
}

/// Resolves MCP server `instructions` from an optional base override and ordered append snippets.
pub fn resolve_instructions(override_text: Option<&str>, appends: &[String]) -> String {
    let base = override_text
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_INSTRUCTIONS);
    let mut out = String::from(base);
    if let Some(extra) = resolve_appended_text(appends) {
        out.push('\n');
        out.push_str(&extra);
    }
    out
}

/// Parses `<TOOL>=<TEXT>` tool description appends, splitting on the first `=` and validating tool names.
pub fn parse_tool_description_appends(entries: &[String]) -> Result<BTreeMap<String, String>, String> {
    let mut map: BTreeMap<String, String> = BTreeMap::new();
    let known = KNOWN_TOOL_NAMES.join(", ");
    for raw in entries {
        let Some((tool_raw, text_raw)) = raw.split_once('=') else {
            return Err(format!(
                "invalid --append-tool-description {raw:?}: expected <tool>=<text> (known tools: {known})"
            ));
        };
        let tool = tool_raw.trim();
        if !KNOWN_TOOL_NAMES.contains(&tool) {
            return Err(format!(
                "unknown tool {tool:?} in --append-tool-description (known tools: {known})"
            ));
        }
        append_tool_description_entry(&mut map, tool, text_raw);
    }
    Ok(map)
}

/// Appends trimmed `text_raw` to `tool`'s entry (newline-joined); blank text is ignored.
pub fn append_tool_description_entry(map: &mut BTreeMap<String, String>, tool: &str, text_raw: &str) {
    let text = text_raw.trim();
    if text.is_empty() {
        return;
    }
    map.entry(tool.to_string())
        .and_modify(|existing| {
            existing.push('\n');
            existing.push_str(text);
        })
        .or_insert_with(|| text.to_string());
}

/// Merges per-request tool description appends on top of the server-level ones.
pub fn merge_tool_description_appends(
    base: &BTreeMap<String, String>,
    extra: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut merged = BTreeMap::new();
    for (tool, text) in base.iter().chain(extra.iter()) {
        append_tool_description_entry(&mut merged, tool, text);
    }
    merged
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wait_sec_and_tail_lines() {
        assert_eq!(DEFAULT_WAIT_SEC, 15);
        assert_eq!(MAX_WAIT_SEC, 25);
        assert_eq!(DEFAULT_RUN_TAIL_LINES, 60);
        assert_eq!(DEFAULT_RUN_OUTPUT_MAX_BYTES, 12 * 1024);

        assert_eq!(WaitSec::from_opt(None, DEFAULT_WAIT_SEC).as_secs(), 15);
        assert_eq!(WaitSec::from_opt(Some(-5), DEFAULT_WAIT_SEC).as_secs(), 0);
        assert_eq!(WaitSec::from_opt(Some(99), DEFAULT_WAIT_SEC).as_secs(), 25);
        assert_eq!(WaitSec::from_opt(Some(20), DEFAULT_WAIT_SEC).as_secs(), 20);

        assert_eq!(TailLines::from_opt(None).get(), 100);
        assert_eq!(TailLines::from_opt(Some(0)).get(), 100);
        assert_eq!(TailLines::from_opt(Some(25)).get(), 25);
        assert_eq!(TailLines::from_opt_or(None, DEFAULT_RUN_TAIL_LINES).get(), 60);
        assert_eq!(TailLines::from_opt_or(Some(0), DEFAULT_RUN_TAIL_LINES).get(), 60);
        assert_eq!(TailLines::from_opt_or(Some(12), DEFAULT_RUN_TAIL_LINES).get(), 12);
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

        assert!(ShellCommand { bin: "/opt/homebrew/bin/bash".into(), flag: "-lc".into() }.is_bash());
        assert!(ShellCommand { bin: "/usr/local/bin/bash".into(), flag: "-lc".into() }.is_bash());
        assert!(ShellCommand { bin: "/bin/bash".into(), flag: "-lc".into() }.is_bash());
        assert!(ShellCommand { bin: "/usr/bin/bash".into(), flag: "-lc".into() }.is_bash());
        assert!(!ShellCommand { bin: "/bin/zsh".into(), flag: "-lc".into() }.is_bash());
        assert!(!ShellCommand { bin: "/bin/sh".into(), flag: "-c".into() }.is_bash());

        assert_eq!(
            resolve_shell_with(None, |p| matches!(
                p.to_str(),
                Some("/opt/homebrew/bin/bash" | "/bin/bash")
            )),
            ShellCommand {
                bin: "/opt/homebrew/bin/bash".into(),
                flag: "-lc".into()
            }
        );
        assert_eq!(
            resolve_shell_with(None, |p| matches!(
                p.to_str(),
                Some("/usr/local/bin/bash" | "/bin/bash")
            )),
            ShellCommand {
                bin: "/usr/local/bin/bash".into(),
                flag: "-lc".into()
            }
        );
        assert_eq!(
            resolve_shell_with(None, |p| p == Path::new("/bin/bash")),
            ShellCommand {
                bin: "/bin/bash".into(),
                flag: "-lc".into()
            }
        );
        assert_eq!(
            resolve_shell_with(None, |p| p == Path::new("/usr/bin/bash")),
            ShellCommand {
                bin: "/usr/bin/bash".into(),
                flag: "-lc".into()
            }
        );
        assert_eq!(
            resolve_shell_with(None, |_| false),
            ShellCommand {
                bin: "/bin/sh".into(),
                flag: "-c".into()
            }
        );
        assert_eq!(
            resolve_shell_with(Some("/bin/zsh"), |_| true),
            ShellCommand {
                bin: "/bin/zsh".into(),
                flag: "-lc".into()
            }
        );
        assert_eq!(
            resolve_shell_with(Some("/bin/sh"), |_| true),
            ShellCommand {
                bin: "/bin/sh".into(),
                flag: "-c".into()
            }
        );

        let cli = Cli::parse_from_slice(&["--path", "api", "--name", "  ", "--idle-timeout", "5m"]).unwrap();
        let cfg = ServerConfig::from_cli(cli).unwrap();
        assert_eq!(cfg.mcp_path, "/api");
        assert_eq!(cfg.server_name, DEFAULT_SERVER_NAME);
        assert_eq!(cfg.instructions, DEFAULT_INSTRUCTIONS);
        assert!(cfg.tool_description_appends.is_empty());
        assert_eq!(cfg.idle_timeout, Some(Duration::from_secs(300)));

        let inst_cli = Cli::parse_from_slice(&[
            "--instructions",
            "Custom base.",
            "--append-instructions",
            "Use rg and fd.",
            "--append-instructions",
            "Use jq.",
            "--append-tool-description",
            "run_command=Available: rg, jq.",
            "--append-tool-description=run_command=Set FOO=1 BAR=2.",
        ])
        .unwrap();
        let inst_cfg = ServerConfig::from_cli(inst_cli).unwrap();
        assert_eq!(inst_cfg.instructions, "Custom base.\nUse rg and fd.\nUse jq.");
        assert_eq!(
            inst_cfg
                .tool_description_appends
                .get("run_command")
                .map(String::as_str),
            Some("Available: rg, jq.\nSet FOO=1 BAR=2.")
        );

        for bad_desc in [
            vec!["--append-tool-description", "missing equals"],
            vec!["--append-tool-description", "unknown_tool=hello"],
        ] {
            let bad_desc_cli = Cli::parse_from_slice(&bad_desc).unwrap();
            assert!(
                ServerConfig::from_cli(bad_desc_cli).is_err(),
                "expected err for {bad_desc:?}"
            );
        }

        let bad_cli = Cli::parse_from_slice(&["--block-pattern", "["]).unwrap();
        assert!(ServerConfig::from_cli(bad_cli).is_err());

        let ws_token_cli = Cli::parse_from_slice(&["--token", "   "]).unwrap();
        let ws_cfg = ServerConfig::from_cli(ws_token_cli).unwrap();
        assert_eq!(ws_cfg.auth_token, None);

        let tok_cli = Cli::parse_from_slice(&["--token", "  secret-123  "]).unwrap();
        let tok_cfg = ServerConfig::from_cli(tok_cli).unwrap();
        assert_eq!(tok_cfg.auth_token.as_deref(), Some("secret-123"));
    }

    #[test]
    fn test_resolve_instructions() {
        assert_eq!(resolve_appended_text(&[]), None);
        assert_eq!(
            resolve_appended_text(&["  ".to_string(), "\n\t".to_string()]),
            None
        );
        assert_eq!(
            resolve_appended_text(&["  line 1  ".to_string(), "".to_string(), "line 2".to_string()]),
            Some("line 1\nline 2".to_string())
        );
        assert_eq!(resolve_instructions(None, &[]), DEFAULT_INSTRUCTIONS);
        assert_eq!(resolve_instructions(Some("   "), &[]), DEFAULT_INSTRUCTIONS);
        assert_eq!(
            resolve_instructions(
                None,
                &[
                    "  ".to_string(),
                    "  Available tools: rg, jq.  ".to_string(),
                    "\n".to_string(),
                    "Use uv for Python.".to_string(),
                ]
            ),
            format!("{DEFAULT_INSTRUCTIONS}\nAvailable tools: rg, jq.\nUse uv for Python.")
        );
        assert_eq!(
            resolve_instructions(Some("  Custom instructions.  "), &[]),
            "Custom instructions."
        );
        assert_eq!(
            resolve_instructions(
                Some("Custom base."),
                &["Extra 1.".to_string(), "  Extra 2. ".to_string()]
            ),
            "Custom base.\nExtra 1.\nExtra 2."
        );
    }

    #[test]
    fn test_parse_tool_description_appends() {
        assert!(parse_tool_description_appends(&[]).unwrap().is_empty());

        let parsed = parse_tool_description_appends(&[
            "run_command=   ".to_string(),
            " run_command = Available: rg, jq. ".to_string(),
            "run_command=Set FOO=1 BAR=2".to_string(),
            "get_task_status=Poll every 5s.".to_string(),
        ])
        .unwrap();
        assert_eq!(
            parsed.get("run_command").map(String::as_str),
            Some("Available: rg, jq.\nSet FOO=1 BAR=2")
        );
        assert_eq!(
            parsed.get("get_task_status").map(String::as_str),
            Some("Poll every 5s.")
        );
        assert_eq!(parsed.len(), 2);

        for bad in ["no_equals", "   ", "run_cmd=legacy", "=missing_tool"] {
            assert!(
                parse_tool_description_appends(&[bad.to_string()]).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn test_merge_tool_description_appends() {
        let map = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
        };
        assert!(merge_tool_description_appends(&map(&[]), &map(&[])).is_empty());
        let base = map(&[("run_command", "cli"), ("list_tasks", "only-cli")]);
        assert_eq!(merge_tool_description_appends(&base, &map(&[])), base);
        assert_eq!(
            merge_tool_description_appends(&map(&[]), &map(&[("run_command", "  q  ")])),
            map(&[("run_command", "q")])
        );
        let merged = merge_tool_description_appends(
            &base,
            &map(&[
                ("run_command", " query "),
                ("cancel_task", "only-query"),
                ("get_task_status", "   "),
            ]),
        );
        assert_eq!(
            merged,
            map(&[
                ("run_command", "cli\nquery"),
                ("list_tasks", "only-cli"),
                ("cancel_task", "only-query"),
            ])
        );
        assert_eq!(base.get("run_command").map(String::as_str), Some("cli"));

        let messy = map(&[("run_command", "  cli  "), ("get_task_status", "   ")]);
        assert_eq!(
            merge_tool_description_appends(
                &messy,
                &map(&[("run_command", "query"), ("get_task_status", "status")])
            ),
            map(&[("run_command", "cli\nquery"), ("get_task_status", "status")])
        );
    }

    #[test]
    fn test_cli_env_flags_and_errors() {
        let env_map = |k: &str| match k {
            "MCPRUN_ADDR" => Some("0.0.0.0:9000".to_string()),
            "MCPRUN_PATH" => Some("custom".to_string()),
            "MCPRUN_NAME" => Some("env-srv".to_string()),
            "MCPRUN_INSTRUCTIONS" => Some("Env instructions.".to_string()),
            "MCPRUN_APPEND_INSTRUCTIONS" => Some("Env append.".to_string()),
            "MCPRUN_APPEND_TOOL_DESCRIPTION" => Some("run_command=Env desc.".to_string()),
            "MCPRUN_TOKEN" => Some("env-secret".to_string()),
            "MCPRUN_SHELL" => Some("/bin/sh".to_string()),
            "MCPRUN_TIMEOUT" => Some("45".to_string()),
            "MCPRUN_MAX_CONCURRENT" => Some("3".to_string()),
            "MCPRUN_MAX_TASKS" => Some("99".to_string()),
            "MCPRUN_TASK_TTL" => Some("120".to_string()),
            "MCPRUN_IDLE_TIMEOUT" => Some("10m".to_string()),
            "MCPRUN_ALLOW_DANGEROUS" => Some("true".to_string()),
            "MCPRUN_VERBOSE" => Some("1".to_string()),
            _ => None,
        };
        let CliAction::Run(cli) = Cli::parse_with_env(
            [
                "--addr=127.0.0.1:7000",
                "--instructions=CLI instructions.",
                "--append-instructions",
                "CLI append 1.",
                "--append-instructions=CLI append 2.",
                "--append-tool-description",
                "run_command=CLI desc 1.",
                "--append-tool-description=run_command=Set FOO=1.",
                "--token=cli-secret",
                "--block-pattern",
                "foo",
                "--block-pattern=bar",
            ]
            .into_iter()
            .map(str::to_string),
            env_map,
        )
        .unwrap() else {
            panic!("expected Run");
        };
        assert_eq!(cli.addr, "127.0.0.1:7000");
        assert_eq!(cli.path, "custom");
        assert_eq!(cli.name, "env-srv");
        assert_eq!(cli.instructions.as_deref(), Some("CLI instructions."));
        assert_eq!(
            cli.append_instructions,
            vec!["Env append.", "CLI append 1.", "CLI append 2."]
        );
        assert_eq!(
            cli.append_tool_description,
            vec![
                "run_command=Env desc.",
                "run_command=CLI desc 1.",
                "run_command=Set FOO=1.",
            ]
        );
        assert_eq!(cli.token.as_deref(), Some("cli-secret"));
        assert_eq!(cli.shell.as_deref(), Some("/bin/sh"));
        assert_eq!(cli.timeout, 45);
        assert_eq!(cli.max_concurrent, 3);
        assert_eq!(cli.max_tasks, 99);
        assert_eq!(cli.task_ttl, 120);
        assert_eq!(cli.idle_timeout.as_deref(), Some("10m"));
        assert!(cli.allow_dangerous);
        assert!(cli.verbose);
        assert_eq!(cli.block_patterns, vec!["foo", "bar"]);

        let CliAction::Run(env_only_cli) =
            Cli::parse_with_env(Vec::<String>::new(), env_map).unwrap()
        else {
            panic!("expected Run");
        };
        assert_eq!(env_only_cli.token.as_deref(), Some("env-secret"));
        assert_eq!(
            env_only_cli.instructions.as_deref(),
            Some("Env instructions.")
        );
        assert_eq!(env_only_cli.append_instructions, vec!["Env append."]);
        assert_eq!(
            env_only_cli.append_tool_description,
            vec!["run_command=Env desc."]
        );

        let flag_cli = Cli::parse_from_slice(&[
            "--path=/p",
            "--name=n",
            "--shell=/bin/bash",
            "--idle-timeout=3m",
            "--timeout=12",
            "--max-concurrent=2",
            "--max-tasks=50",
            "--task-ttl=90",
            "--allow-dangerous",
            "--verbose",
        ])
        .unwrap();
        assert_eq!(flag_cli.timeout, 12);
        assert_eq!(flag_cli.max_concurrent, 2);
        assert_eq!(flag_cli.max_tasks, 50);
        assert_eq!(flag_cli.task_ttl, 90);
        assert!(flag_cli.allow_dangerous);
        assert!(flag_cli.verbose);

        let help = Cli::parse_with_env(["--help".to_string()], |_| None).unwrap();
        assert!(matches!(
            help,
            CliAction::PrintAndExit(s)
                if s.contains("--addr")
                    && s.contains("--instructions")
                    && s.contains("--append-instructions")
                    && s.contains("--append-tool-description")
        ));
        let ver = Cli::parse_with_env(["-V".to_string()], |_| None).unwrap();
        assert!(matches!(ver, CliAction::PrintAndExit(s) if s.contains(env!("CARGO_PKG_VERSION"))));

        for bad in [
            vec!["--unknown"],
            vec!["positional"],
            vec!["--addr"],
            vec!["--timeout", "abc"],
            vec!["--verbose=true"],
            vec!["--allow-dangerous=1"],
            vec!["--help"],
        ] {
            assert!(Cli::parse_from_slice(&bad).is_err(), "expected err for {bad:?}");
        }
        assert!(Cli::parse_with_env(Vec::<String>::new(), |k| {
            (k == "MCPRUN_VERBOSE").then(|| "maybe".to_string())
        })
        .is_err());
        assert!(Cli::parse_with_env(Vec::<String>::new(), |k| {
            (k == "MCPRUN_TIMEOUT").then(|| "nope".to_string())
        })
        .is_err());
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
