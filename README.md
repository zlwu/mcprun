# mcprun

Lightweight, single-binary Rust MCP Streamable HTTP server for executing host shell commands outside a client sandbox (macOS / Unix).

Zero-config HTTP-only MCP server with pure in-memory output buffering, only 3 leaf crate dependencies (`httparse`, `libc`, `regex-lite`, zero transitive dependencies), and ultra-compact release builds (~494 KiB on stable Rust; ~234 KiB with nightly `-Z build-std`).

## Features

- **Native MCP Streamable HTTP**: Single endpoint (default `/mcp`) supporting JSON-RPC 2.0 `POST` (single & batch), `GET` SSE keepalive stream, `DELETE` session termination, `OPTIONS`, `GET /health`, and optional Bearer authentication (`--token` / `MCPRUN_TOKEN`).
- **Fast Sync + Compact Output**: Fast commands return a compact payload (`status`, `exit_code`, `duration_ms`, ANSI-cleaned `output_tail`, `truncated`) within `wait_sec` (default `15s`, max `25s`); longer-running, failed, or byte-capped commands include `task_id` for polling via `get_task_status`.
- **Pure In-Memory Ring Buffer**: Keeps up to 256 KiB of combined `stdout`/`stderr` per task in memory with ANSI/CR stripping, head+tail line summary (`1/4 head + omitted + 3/4 tail` when `tail_lines >= 20`), and a UTF-8 safe 12 KiB `run_command` output cap (no log files written to disk).
- **Process-Group Supervision**: Spawns commands in their own process group (`setpgid`) and terminates with `SIGTERM` followed by `SIGKILL` after 5s on cancellation, timeout, or graceful shutdown.
- **Dangerous Command Filter**: Built-in regex filter blocking common destructive patterns (e.g. `rm -rf /`, `git push --force`, `git reset --hard`, `mkfs`, `dd of=/dev/`, `chmod -R 777 /`, fork bomb, `shutdown`/`reboot`), toggleable or extensible via CLI flags.
- **Size-Optimized Binary**: Built with `opt-level = "z"`, LTO, `codegen-units = 1`, `panic = "abort"`, stripped symbols, and only 3 zero-transitive-dependency crates (`httparse`, `libc`, `regex-lite`) over pure `std` threads/TCP/JSON/CLI/time (~494 KiB on stable Rust; ~234 KiB in release builds with nightly `-Z build-std` + `-C panic=immediate-abort`).

## Quick Start

Build and run (stable Rust, ~494 KiB):

```bash
cargo build --release
./target/release/mcprun
```

Or build the ultra-compact release binary (nightly Rust with `rust-src`, ~234 KiB):

```bash
RUSTFLAGS="-Z location-detail=none -C force-unwind-tables=no -Z unstable-options -C panic=immediate-abort" \
  cargo +nightly build --release -Z build-std=std,panic_abort
./target/release/mcprun
```

By default, `mcprun` listens on `http://127.0.0.1:8765/mcp`.

### MCP Client Configuration

```json
{
  "mcpServers": {
    "mcprun": {
      "httpUrl": "http://127.0.0.1:8765/mcp"
    }
  }
}
```

### Per-Client Tool Description via Query Parameters

Append text to a tool's description per client by adding query parameters named after the tool to the endpoint URL (`run_command`, `get_task_status`, `cancel_task`, `list_tasks`):

```json
{
  "mcpServers": {
    "mcprun": {
      "httpUrl": "http://127.0.0.1:8765/mcp?run_command=Available+CLI+tools%3A+rg%2C+jq."
    }
  }
}
```

- Values are URL-encoded (`+` / `%20` for spaces, `%0A` for newlines); malformed encoding returns `400 Bad Request`.
- A key may repeat; values are joined with newlines. Unknown keys and blank values are ignored.
- Final order: built-in description, then `--append-tool-description`, then the query value.
- The query given at `initialize` is remembered for that session; a query on a later request overrides it per tool.

## Exposed MCP Tools

All tools declare `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, and `openWorldHint: false` in `tools/list` annotations to avoid repetitive client approval prompts.

| Tool | Description |
| --- | --- |
| `run_command` | Execute a host shell command (`command`, optional `cwd`, `wait_sec` `0..=25` default `15`, `timeout_sec`, `tail_lines` default `60`, output capped at 12 KiB). |
| `get_task_status` | Poll task status, exit code, `output_tail`, and `truncated` flag (supports long-polling via `wait_sec` up to `25s`, `tail_lines` default `100`). |
| `cancel_task` | Cancel a queued or running task (`SIGTERM` -> 5s -> `SIGKILL` to its process group). |
| `list_tasks` | List recent or active tasks sorted newest first (filterable by `status` and `limit`). |

## CLI Options & Environment Variables

| Flag | Env Var | Default | Description |
| --- | --- | --- | --- |
| `--addr <ADDR>` | `MCPRUN_ADDR` | `127.0.0.1:8765` | HTTP listen address. |
| `--path <PATH>` | `MCPRUN_PATH` | `/mcp` | MCP HTTP endpoint path. |
| `--name <NAME>` | `MCPRUN_NAME` | `mcprun` | Server `name` and `title` in `initialize`. |
| `--instructions <TEXT>` | `MCPRUN_INSTRUCTIONS` | Built-in default | Override MCP server `instructions` in `initialize`. |
| `--append-instructions <TEXT>` | `MCPRUN_APPEND_INSTRUCTIONS` | — | Append to MCP server `instructions` (repeatable on CLI). |
| `--append-tool-description <TOOL=TEXT>` | `MCPRUN_APPEND_TOOL_DESCRIPTION` | — | Append text to a tool's description (e.g. `run_command=...`; repeatable on CLI). |
| `--token <TOKEN>` | `MCPRUN_TOKEN` | — | Optional Bearer auth token for `/mcp` (`OPTIONS` and `/health` exempt). |
| `--shell <SHELL>` | `MCPRUN_SHELL` | `bash -lc` (Homebrew / `/bin/bash` / `/usr/bin/bash`, fallback `/bin/sh -c`) | Shell binary override. |
| `--timeout <SEC>` | `MCPRUN_TIMEOUT` | `300` | Default per-command timeout in seconds. |
| `--max-concurrent <N>` | `MCPRUN_MAX_CONCURRENT` | `8` | Global concurrent command limit. |
| `--max-tasks <N>` | `MCPRUN_MAX_TASKS` | `200` | Max terminal tasks retained in memory. |
| `--task-ttl <SEC>` | `MCPRUN_TASK_TTL` | `86400` | Retention duration for terminal tasks. |
| `--idle-timeout <DUR>` | `MCPRUN_IDLE_TIMEOUT` | `0` (disabled) | Idle auto-shutdown duration (e.g. `30m`, `1h30m`). |
| `--allow-dangerous` | `MCPRUN_ALLOW_DANGEROUS` | `false` | Disable the built-in dangerous command filter. |
| `--block-pattern <RE>` | — | — | Add an extra dangerous command regex (repeatable). |
| `--verbose` | `MCPRUN_VERBOSE` | `false` | Print detailed HTTP, RPC, and command logs. |

## Security Notes

- By default, `mcprun` binds to `127.0.0.1:8765` with HTTP authentication disabled (`auth=none`). Binding to a non-loopback address without `--token` / `MCPRUN_TOKEN` emits a `SECURITY WARNING` at startup.
- When exposing `mcprun` beyond loopback, set `--token` / `MCPRUN_TOKEN` to require constant-time `Authorization: Bearer <token>` checks on `/mcp` requests.
- Commands execute with the privileges of the user running `mcprun`. Keep the built-in dangerous pattern filter enabled unless you explicitly need `--allow-dangerous`.
