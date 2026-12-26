use mcprun::ansi::Logger;
use mcprun::config::{Cli, DEFAULT_INSTRUCTIONS, ServerConfig, ShellCommand, resolve_shell};
use mcprun::http::{
    AppState, DEFAULT_SESSION_TTL, HttpRequest, HttpResponse, SessionStore, handle_http_request,
};
use mcprun::json::{JsonValue, parse_json};
use mcprun::mcp::McpDispatcher;
use mcprun::safety::CommandFilter;
use mcprun::server::{bind_and_run, run_server_with_listener};
use mcprun::sync::ShutdownSignal;
use mcprun::task::{TaskConfig, TaskManager};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn test_app_with_shell(
    server_name: &str,
    verbose: bool,
    auth_token: Option<&str>,
    shell: ShellCommand,
) -> (Arc<AppState>, Arc<TaskManager>, ShutdownSignal) {
    let filter = CommandFilter::new(false, &[]).unwrap();
    let tasks = Arc::new(TaskManager::new(TaskConfig {
        shell,
        default_timeout_sec: 30,
        max_concurrent: 4,
        max_tasks: 200,
        task_ttl: Duration::from_secs(3600),
        filter,
        logger: Logger::disabled(),
        verbose,
    }));
    let sessions = Arc::new(SessionStore::new(DEFAULT_SESSION_TTL));
    let dispatcher = Arc::new(McpDispatcher::new(
        Arc::clone(&tasks),
        server_name.to_string(),
    ));
    let shutdown = ShutdownSignal::new().unwrap();
    let state = Arc::new(AppState {
        dispatcher,
        tasks: Arc::clone(&tasks),
        sessions,
        mcp_path: "/mcp".to_string(),
        auth_token: auth_token.map(str::to_string),
        shutdown: shutdown.clone(),
        logger: Logger::disabled(),
        verbose,
    });
    (state, tasks, shutdown)
}

fn test_app_with_options(
    server_name: &str,
    verbose: bool,
    auth_token: Option<&str>,
) -> (Arc<AppState>, Arc<TaskManager>, ShutdownSignal) {
    test_app_with_shell(
        server_name,
        verbose,
        auth_token,
        ShellCommand {
            bin: "/bin/sh".to_string(),
            flag: "-c".to_string(),
        },
    )
}

fn test_app_with_verbose(
    server_name: &str,
    verbose: bool,
) -> (Arc<AppState>, Arc<TaskManager>, ShutdownSignal) {
    test_app_with_options(server_name, verbose, None)
}

fn test_app(server_name: &str) -> (Arc<AppState>, Arc<TaskManager>, ShutdownSignal) {
    test_app_with_verbose(server_name, false)
}

fn send_req(
    app: &AppState,
    method: &str,
    uri: &str,
    headers: Vec<(&str, &str)>,
    body: &str,
) -> HttpResponse {
    let hdrs = headers
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    handle_http_request(app, HttpRequest::new(method, uri, hdrs, body.as_bytes().to_vec()))
}

fn post_mcp(app: &AppState, session_id: Option<&str>, body: &str) -> (u16, Option<String>, Vec<u8>) {
    post_mcp_uri(app, "/mcp", session_id, body)
}

fn post_mcp_uri(
    app: &AppState,
    uri: &str,
    session_id: Option<&str>,
    body: &str,
) -> (u16, Option<String>, Vec<u8>) {
    let mut headers = vec![
        ("Content-Type", "application/json"),
        ("Accept", "application/json, text/event-stream"),
    ];
    if let Some(sid) = session_id {
        headers.push(("Mcp-Session-Id", sid));
    }
    let resp = send_req(app, "POST", uri, headers, body);
    let sid_out = resp.header("Mcp-Session-Id");
    let sid_opt = (!sid_out.is_empty()).then(|| sid_out.to_string());
    (resp.status, sid_opt, resp.body)
}

fn post_json_str(app: &AppState, session_id: Option<&str>, body: &str) -> (u16, Option<String>, JsonValue) {
    let (status, sid_out, bytes) = post_mcp(app, session_id, body);
    let val = if bytes.is_empty() {
        JsonValue::Null
    } else {
        parse_json(&bytes).unwrap()
    };
    (status, sid_out, val)
}

fn make_app_from_cli(args: &[&str]) -> Arc<AppState> {
    let cli = Cli::parse_from_slice(args).unwrap();
    let cfg = ServerConfig::from_cli(cli).unwrap();
    let tasks = Arc::new(TaskManager::new(TaskConfig {
        shell: cfg.shell,
        default_timeout_sec: cfg.default_timeout_sec,
        max_concurrent: cfg.max_concurrent,
        max_tasks: cfg.max_tasks,
        task_ttl: cfg.task_ttl,
        filter: cfg.filter,
        logger: Logger::disabled(),
        verbose: cfg.verbose,
    }));
    let dispatcher = Arc::new(McpDispatcher::with_options(
        Arc::clone(&tasks),
        cfg.server_name,
        cfg.instructions,
        &cfg.tool_description_appends,
    ));
    Arc::new(AppState {
        dispatcher,
        tasks,
        sessions: Arc::new(SessionStore::new(DEFAULT_SESSION_TTL)),
        mcp_path: cfg.mcp_path,
        auth_token: cfg.auth_token,
        shutdown: ShutdownSignal::new().unwrap(),
        logger: Logger::disabled(),
        verbose: false,
    })
}

fn parse_tool_json(resp: &JsonValue) -> (JsonValue, bool) {
    let result = &resp["result"];
    let is_err = result["isError"].as_bool().unwrap_or(false);
    let text = result["content"][0]["text"].as_str().unwrap_or("");
    let parsed = parse_json(text.as_bytes()).unwrap_or_else(|_| JsonValue::Str(text.to_string()));
    (parsed, is_err)
}

#[test]
fn test_mcp_lifecycle_batch_and_errors() {
    let (app, _tasks, _tx) = test_app_with_verbose("CustomMcprun", true);

    // 0. initialize notification MUST NOT create/leak a session
    let (status, init_notif_sid, bytes) = post_mcp(
        &app,
        None,
        r#"{"jsonrpc":"2.0","method":"initialize"}"#,
    );
    assert_eq!(status, 202);
    assert!(init_notif_sid.is_none());
    assert!(bytes.is_empty());

    // 1. initialize
    let (status, sid, body) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"test-client","version":"1.0"}}}"#,
    );
    assert_eq!(status, 200);
    let sid = sid.expect("Mcp-Session-Id header missing");
    assert!(sid.starts_with("mcp-"));
    assert_eq!(body["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(body["result"]["serverInfo"]["name"], "CustomMcprun");
    assert_eq!(body["result"]["serverInfo"]["title"], "CustomMcprun");

    // 2. notifications/initialized -> 202 empty
    let (status, _, bytes) = post_mcp(
        &app,
        Some(&sid),
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
    );
    assert_eq!(status, 202);
    assert!(bytes.is_empty());

    // 3. ping
    let (status, _, body) = post_json_str(
        &app,
        Some(&sid),
        r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#,
    );
    assert_eq!(status, 200);
    assert_eq!(body["result"], JsonValue::Object(vec![]));

    // 4. tools/list -> exact 4 tools, readOnlyHint=true, no lock_mode
    let (status, _, body) = post_json_str(
        &app,
        Some(&sid),
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#,
    );
    assert_eq!(status, 200);
    let tools = body["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec!["run_command", "get_task_status", "cancel_task", "list_tasks"]
    );
    for t in tools {
        assert_eq!(t["annotations"]["readOnlyHint"], true);
        assert_eq!(t["annotations"]["destructiveHint"], false);
    }
    let run_props = &tools[0]["inputSchema"]["properties"];
    assert!(run_props.get("lock_mode").is_none());

    // 5. Batch request (1 notification + 2 calls + 1 invalid object)
    let (status, _, batch_body) = post_json_str(
        &app,
        Some(&sid),
        r#"[{"jsonrpc":"2.0","method":"notifications/ping"},{"jsonrpc":"2.0","id":10,"method":"ping"},{"jsonrpc":"2.0","id":11,"method":"unknown/method"},{}]"#,
    );
    assert_eq!(status, 200);
    let arr = batch_body.as_array().unwrap();
    assert_eq!(arr.len(), 3);
    assert_eq!(arr[0]["id"], 10);
    assert_eq!(arr[1]["id"], 11);
    assert_eq!(arr[1]["error"]["code"], -32601);
    assert_eq!(arr[2]["error"]["code"], -32600);

    // 6. Error codes: -32700, -32600, -32602
    let (status, _, bytes) = post_mcp(&app, Some(&sid), "{bad json");
    assert_eq!(status, 400);
    let v = parse_json(&bytes).unwrap();
    assert_eq!(v["error"]["code"], -32700);

    let (status, _, v) = post_json_str(&app, Some(&sid), "[]");
    assert_eq!(status, 400);
    assert_eq!(v["error"]["code"], -32600);

    let (status, _, v) = post_json_str(&app, Some(&sid), "{}");
    assert_eq!(status, 200);
    assert_eq!(v["error"]["code"], -32600);

    let (status, _, v) = post_json_str(
        &app,
        Some(&sid),
        r#"{"jsonrpc":"2.0","id":12,"method":"tools/call","params":123}"#,
    );
    assert_eq!(status, 200);
    assert_eq!(v["error"]["code"], -32602);

    // 7. DELETE session -> 200, subsequent call -> 404, DELETE again -> 404
    let del_resp = send_req(&app, "DELETE", "/mcp", vec![("Mcp-Session-Id", &sid)], "");
    assert_eq!(del_resp.status, 200);

    let del_again = send_req(&app, "DELETE", "/mcp", vec![("Mcp-Session-Id", &sid)], "");
    assert_eq!(del_again.status, 404);

    let (status, _, _) = post_json_str(
        &app,
        Some(&sid),
        r#"{"jsonrpc":"2.0","id":13,"method":"ping"}"#,
    );
    assert_eq!(status, 404);
}

#[test]
fn test_run_command_sync_async_cancel_list_and_filter() {
    let (app, _tasks, _tx) = test_app("mcprun");

    // 1. Fast sync command: stdout + stderr + ANSI strip + cwd + clean schema
    let tmp_dir = std::env::temp_dir().join(format!("mcprun-test-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let req_body = JsonValue::object(vec![
        ("jsonrpc", JsonValue::Str("2.0".into())),
        ("id", JsonValue::Int(1)),
        ("method", JsonValue::Str("tools/call".into())),
        (
            "params",
            JsonValue::object(vec![
                ("name", JsonValue::Str("run_command".into())),
                (
                    "arguments",
                    JsonValue::object(vec![
                        (
                            "command",
                            JsonValue::Str(
                                "printf '\\033[32mok-out\\033[0m\\n'; printf 'ok-err\\n' >&2; pwd"
                                    .into(),
                            ),
                        ),
                        ("cwd", JsonValue::Str(tmp_dir.to_string_lossy().into_owned())),
                        ("wait_sec", JsonValue::Int(5)),
                    ]),
                ),
            ]),
        ),
    ])
    .to_json_string();
    let (_, _, resp) = post_json_str(&app, None, &req_body);
    let (out, is_err) = parse_tool_json(&resp);
    assert!(!is_err, "unexpected error: {out:?}");
    assert_eq!(out["status"], "done");
    assert_eq!(out["exit_code"], 0);
    assert_eq!(out["truncated"], false);
    assert!(out.get("duration_ms").is_some());
    assert!(out.get("task_id").is_none(), "compact response should omit task_id on clean exit=0: {out:?}");
    assert!(out.get("seq").is_none());
    assert!(out.get("command").is_none());
    assert!(out.get("cwd").is_none());
    assert!(out.get("pid").is_none());
    assert!(out.get("agent").is_none());
    assert!(out.get("log_path").is_none());
    let tail = out["output_tail"].as_str().unwrap();
    assert!(tail.contains("ok-out"), "tail={tail}");
    assert!(tail.contains("ok-err"), "tail={tail}");
    let canon_tmp = std::fs::canonicalize(&tmp_dir).unwrap();
    assert!(tail.contains(canon_tmp.to_string_lossy().as_ref()), "tail={tail}");
    let _ = std::fs::remove_dir_all(&tmp_dir);

    // 1.5 Non-zero exit preserves task_id for follow-up inspection
    let (_, _, fail_resp) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"run_command","arguments":{"command":"echo fail-out; exit 2","wait_sec":5}}}"#,
    );
    let (fail_out, is_err) = parse_tool_json(&fail_resp);
    assert!(!is_err);
    assert_eq!(fail_out["status"], "failed");
    assert_eq!(fail_out["exit_code"], 2);
    assert!(fail_out["task_id"].as_str().unwrap().starts_with("task-"));

    // 1.6 >12 KiB output preserves task_id so get_task_status can fetch untruncated ring buffer output
    let (_, _, big_resp) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":16,"method":"tools/call","params":{"name":"run_command","arguments":{"command":"awk 'BEGIN { for (i=1; i<=500; i++) printf \"row-%04d-abcdefghijklmnopqrstuvwxyz0123456789\\n\", i }'","wait_sec":10,"tail_lines":500}}}"#,
    );
    let (big_out, is_err) = parse_tool_json(&big_resp);
    assert!(!is_err);
    assert_eq!(big_out["status"], "done");
    assert_eq!(big_out["truncated"], true);
    let big_tail = big_out["output_tail"].as_str().unwrap();
    assert!(big_tail.len() <= 12 * 1024, "len={}", big_tail.len());
    let big_tid = big_out["task_id"].as_str().unwrap().to_string();
    let follow_body = JsonValue::object(vec![
        ("jsonrpc", JsonValue::Str("2.0".into())),
        ("id", JsonValue::Int(17)),
        ("method", JsonValue::Str("tools/call".into())),
        (
            "params",
            JsonValue::object(vec![
                ("name", JsonValue::Str("get_task_status".into())),
                (
                    "arguments",
                    JsonValue::object(vec![
                        ("task_id", JsonValue::Str(big_tid)),
                        ("tail_lines", JsonValue::Int(500)),
                    ]),
                ),
            ]),
        ),
    ])
    .to_json_string();
    let (_, _, follow_resp) = post_json_str(&app, None, &follow_body);
    let (follow_out, is_err) = parse_tool_json(&follow_resp);
    assert!(!is_err);
    assert_eq!(follow_out["truncated"], false);
    assert!(follow_out["output_tail"].as_str().unwrap().len() > 12 * 1024);

    // 2. Slow command: wait_sec=0 returns immediately, then get_task_status(wait_sec=5) wakes up early
    let (_, _, resp) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"run_command","arguments":{"command":"sleep 0.4; echo slow-done","wait_sec":0}}}"#,
    );
    let (async_out, is_err) = parse_tool_json(&resp);
    assert!(!is_err);
    let task_id = async_out["task_id"].as_str().unwrap().to_string();
    assert!(matches!(
        async_out["status"].as_str().unwrap(),
        "queued" | "running"
    ));

    let poll_body = JsonValue::object(vec![
        ("jsonrpc", JsonValue::Str("2.0".into())),
        ("id", JsonValue::Int(3)),
        ("method", JsonValue::Str("tools/call".into())),
        (
            "params",
            JsonValue::object(vec![
                ("name", JsonValue::Str("get_task_status".into())),
                (
                    "arguments",
                    JsonValue::object(vec![
                        ("task_id", JsonValue::Str(task_id)),
                        ("wait_sec", JsonValue::Int(5)),
                    ]),
                ),
            ]),
        ),
    ])
    .to_json_string();
    let (_, _, poll_resp) = post_json_str(&app, None, &poll_body);
    let (polled, is_err) = parse_tool_json(&poll_resp);
    assert!(!is_err);
    assert_eq!(polled["status"], "done");
    assert_eq!(polled["exit_code"], 0);
    assert!(polled["output_tail"].as_str().unwrap().contains("slow-done"));

    // 3. Cancel long-running process group
    let (_, _, resp) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"run_command","arguments":{"command":"sleep 30","wait_sec":0}}}"#,
    );
    let (long_out, _) = parse_tool_json(&resp);
    let cancel_id = long_out["task_id"].as_str().unwrap().to_string();
    std::thread::sleep(Duration::from_millis(80));

    let cancel_body = JsonValue::object(vec![
        ("jsonrpc", JsonValue::Str("2.0".into())),
        ("id", JsonValue::Int(5)),
        ("method", JsonValue::Str("tools/call".into())),
        (
            "params",
            JsonValue::object(vec![
                ("name", JsonValue::Str("cancel_task".into())),
                (
                    "arguments",
                    JsonValue::object(vec![("task_id", JsonValue::Str(cancel_id.clone()))]),
                ),
            ]),
        ),
    ])
    .to_json_string();
    let (_, _, cancel_resp) = post_json_str(&app, None, &cancel_body);
    let (cancel_out, is_err) = parse_tool_json(&cancel_resp);
    assert!(!is_err);
    assert_eq!(cancel_out["status"], "cancelled");

    // Cancelling already-terminal task reports terminal state
    let (_, _, cancel_again) = post_json_str(&app, None, &cancel_body);
    let (again_out, is_err) = parse_tool_json(&cancel_again);
    assert!(!is_err);
    assert_eq!(again_out["message"], "task already in terminal state");

    // 4. list_tasks filter and limit
    let (_, _, list_resp) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"list_tasks","arguments":{"status":"done","limit":1}}}"#,
    );
    let (list_out, is_err) = parse_tool_json(&list_resp);
    assert!(!is_err);
    let listed = list_out["tasks"].as_array().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["status"], "done");

    // 5. Dangerous command rejected
    let (_, _, danger_resp) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"run_command","arguments":{"command":"rm -rf /"}}}"#,
    );
    let (danger_out, is_err) = parse_tool_json(&danger_resp);
    assert!(is_err);
    assert!(danger_out.as_str().unwrap().contains("blocked"));
}

#[test]
fn test_ring_buffer_truncation_via_run_command() {
    let (app, _tasks, _tx) = test_app("mcprun");
    // Emit >300 KiB so the 256 KiB ring buffer truncates older lines.
    let body = JsonValue::object(vec![
        ("jsonrpc", JsonValue::Str("2.0".into())),
        ("id", JsonValue::Int(1)),
        ("method", JsonValue::Str("tools/call".into())),
        (
            "params",
            JsonValue::object(vec![
                ("name", JsonValue::Str("run_command".into())),
                (
                    "arguments",
                    JsonValue::object(vec![
                        (
                            "command",
                            JsonValue::Str(
                                "awk 'BEGIN { for (i=1; i<=6000; i++) printf \"line-%05d-padding-0123456789abcdefghijklmnopqrstuvwxyz\\n\", i }'"
                                    .into(),
                            ),
                        ),
                        ("wait_sec", JsonValue::Int(10)),
                        ("tail_lines", JsonValue::Int(5)),
                    ]),
                ),
            ]),
        ),
    ])
    .to_json_string();
    let (_, _, resp) = post_json_str(&app, None, &body);
    let (out, is_err) = parse_tool_json(&resp);
    assert!(!is_err, "err={out:?}");
    assert_eq!(out["status"], "done");
    assert_eq!(out["truncated"], true);
    let tail = out["output_tail"].as_str().unwrap();
    let lines: Vec<&str> = tail.lines().collect();
    assert_eq!(lines.len(), 5);
    assert!(lines[4].starts_with("line-06000-"), "last line={}", lines[4]);
}

fn read_http_keepalive_response(stream: &mut TcpStream) -> String {
    let mut raw = Vec::new();
    let mut buf = [0u8; 1024];
    let head_end = loop {
        let n = stream.read(&mut buf).unwrap();
        assert!(n > 0, "unexpected EOF reading HTTP headers");
        raw.extend_from_slice(&buf[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head_str = String::from_utf8_lossy(&raw[..head_end]);
    let content_len = head_str
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case("Content-Length")
                .then(|| v.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    while raw.len() < head_end + content_len {
        let n = stream.read(&mut buf).unwrap();
        assert!(n > 0, "unexpected EOF reading HTTP body");
        raw.extend_from_slice(&buf[..n]);
    }
    String::from_utf8_lossy(&raw[..head_end + content_len]).into_owned()
}

#[test]
fn test_http_options_405_health_and_sse_over_tcp() {
    let (app, _tasks, _tx) = test_app("mcprun");

    // OPTIONS -> 204
    let opt_resp = send_req(&app, "OPTIONS", "/mcp", vec![], "");
    assert_eq!(opt_resp.status, 204);
    assert_eq!(opt_resp.header("Allow"), "GET, POST, DELETE, OPTIONS");

    // PUT -> 405 Method Not Allowed
    let put_resp = send_req(&app, "PUT", "/mcp", vec![], "");
    assert_eq!(put_resp.status, 405);
    assert_eq!(put_resp.header("Allow"), "GET, POST, DELETE, OPTIONS");

    // GET /health -> 200
    let health_resp = send_req(&app, "GET", "/health", vec![], "");
    assert_eq!(health_resp.status, 200);
    let hval = parse_json(&health_resp.body).unwrap();
    assert_eq!(hval["status"], "ok");

    // GET /unknown -> 404
    assert_eq!(send_req(&app, "GET", "/unknown", vec![], "").status, 404);

    // GET /mcp with Accept: application/json -> 406
    let bad_resp = send_req(&app, "GET", "/mcp", vec![("Accept", "application/json")], "");
    assert_eq!(bad_resp.status, 406);

    // GET /mcp with valid Accept -> 200 text/event-stream
    let ok_sse = send_req(&app, "GET", "/mcp", vec![("Accept", "text/event-stream")], "");
    assert_eq!(ok_sse.status, 200);
    assert_eq!(ok_sse.header("Content-Type"), "text/event-stream");
    assert_eq!(ok_sse.body, b": connected\n\n");

    // GET /mcp with unknown Mcp-Session-Id -> 404
    let unknown_sse = send_req(
        &app,
        "GET",
        "/mcp",
        vec![
            ("Accept", "text/event-stream"),
            ("Mcp-Session-Id", "mcp-does-not-exist"),
        ],
        "",
    );
    assert_eq!(unknown_sse.status, 404);

    // Real TCP server: keep-alive + chunked POST + SSE stream
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = ServerConfig {
        configured_addr: addr.to_string(),
        listen_addr: addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
        instructions: DEFAULT_INSTRUCTIONS.into(),
        tool_description_appends: BTreeMap::new(),
        auth_token: None,
        shell: ShellCommand {
            bin: "/bin/sh".into(),
            flag: "-c".into(),
        },
        default_timeout_sec: 10,
        max_concurrent: 2,
        max_tasks: 20,
        task_ttl: Duration::from_secs(60),
        idle_timeout: None,
        filter: CommandFilter::new(false, &[]).unwrap(),
        verbose: true,
    };
    let shutdown = ShutdownSignal::new().unwrap();
    let srv_shutdown = shutdown.clone();
    let srv_handle = std::thread::spawn(move || {
        run_server_with_listener(
            cfg,
            listener,
            srv_shutdown,
            Duration::from_secs(30),
            Logger::disabled(),
        )
    });

    // Keep-alive health + chunked ping on one TCP connection
    let mut keep_stream = TcpStream::connect(addr).unwrap();
    keep_stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    keep_stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        .unwrap();
    let first_resp = read_http_keepalive_response(&mut keep_stream);
    assert!(first_resp.contains("200 OK") && first_resp.contains("\"status\":\"ok\""), "{first_resp}");
    let mut buf = [0u8; 2048];

    let chunk_body = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    let chunk_req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        chunk_body.len(),
        chunk_body
    );
    keep_stream.write_all(chunk_req.as_bytes()).unwrap();
    let mut second_buf = Vec::new();
    keep_stream.read_to_end(&mut second_buf).unwrap();
    let second_resp = String::from_utf8_lossy(&second_buf);
    assert!(second_resp.contains("200 OK") && second_resp.contains("\"result\":{}"), "{second_resp}");

    // Real TCP SSE stream check
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    stream
        .write_all(b"GET /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\n\r\n")
        .unwrap();

    let mut collected = String::new();
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                collected.push_str(&String::from_utf8_lossy(&buf[..n]));
                if collected.contains(": connected\n\n") {
                    break;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => panic!("read sse error: {e}"),
        }
    }
    assert!(
        collected.contains("200 OK") && collected.contains(": connected\n\n"),
        "unexpected SSE response:\n{collected}"
    );

    drop(stream);

    // Malformed HTTP request over TCP triggers 400 Bad Request (covers send_read_error)
    let mut bad_tcp = TcpStream::connect(addr).unwrap();
    bad_tcp
        .write_all(b"NOT_HTTP\r\n\r\n")
        .unwrap();
    let mut bad_resp_buf = Vec::new();
    bad_tcp.read_to_end(&mut bad_resp_buf).unwrap();
    let bad_resp_str = String::from_utf8_lossy(&bad_resp_buf);
    assert!(bad_resp_str.contains("400 Bad Request"), "{bad_resp_str}");

    shutdown.trigger();
    assert!(srv_handle.join().unwrap().is_ok());
}

#[test]
fn test_server_graceful_shutdown_and_idle_timeout() {
    // 1. Idle auto-shutdown
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let listen_addr = listener.local_addr().unwrap();
    let cfg = ServerConfig {
        configured_addr: listen_addr.to_string(),
        listen_addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
        instructions: DEFAULT_INSTRUCTIONS.into(),
        tool_description_appends: BTreeMap::new(),
        auth_token: None,
        shell: ShellCommand {
            bin: "/bin/sh".into(),
            flag: "-c".into(),
        },
        default_timeout_sec: 10,
        max_concurrent: 2,
        max_tasks: 20,
        task_ttl: Duration::from_secs(60),
        idle_timeout: Some(Duration::from_millis(40)),
        filter: CommandFilter::new(false, &[]).unwrap(),
        verbose: false,
    };
    let shutdown = ShutdownSignal::new().unwrap();
    let res = run_server_with_listener(
        cfg,
        listener,
        shutdown,
        Duration::from_millis(20),
        Logger::disabled(),
    );
    assert!(res.is_ok());

    // 2. Graceful shutdown cancels active command and stops accepting promptly
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let listen_addr = listener.local_addr().unwrap();
    let cfg = ServerConfig {
        configured_addr: listen_addr.to_string(),
        listen_addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
        instructions: DEFAULT_INSTRUCTIONS.into(),
        tool_description_appends: BTreeMap::new(),
        auth_token: None,
        shell: ShellCommand {
            bin: "/bin/sh".into(),
            flag: "-c".into(),
        },
        default_timeout_sec: 30,
        max_concurrent: 2,
        max_tasks: 20,
        task_ttl: Duration::from_secs(60),
        idle_timeout: None,
        filter: CommandFilter::new(false, &[]).unwrap(),
        verbose: false,
    };
    let shutdown = ShutdownSignal::new().unwrap();
    let srv_shutdown = shutdown.clone();
    let srv_handle = std::thread::spawn(move || {
        run_server_with_listener(
            cfg,
            listener,
            srv_shutdown,
            Duration::from_secs(30),
            Logger::disabled(),
        )
    });

    // Launch a long-running task via raw HTTP POST
    let mut stream = TcpStream::connect(listen_addr).unwrap();
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"run_command","arguments":{"command":"sleep 30","wait_sec":0}}}"#;
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut resp_buf = Vec::new();
    stream.read_to_end(&mut resp_buf).unwrap();
    let resp_str = String::from_utf8_lossy(&resp_buf);
    assert!(resp_str.contains("200 OK") && resp_str.contains("task-"), "{resp_str}");

    std::thread::sleep(Duration::from_millis(60));
    shutdown.trigger();
    let srv_res = srv_handle.join().unwrap();
    assert!(srv_res.is_ok());

    // 3. bind_and_run succeeds with ephemeral port and fails when port is already bound
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let occ_addr = occupied.local_addr().unwrap();
    let err_cfg = ServerConfig {
        configured_addr: occ_addr.to_string(),
        listen_addr: occ_addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
        instructions: DEFAULT_INSTRUCTIONS.into(),
        tool_description_appends: BTreeMap::new(),
        auth_token: None,
        shell: ShellCommand {
            bin: "/bin/sh".into(),
            flag: "-c".into(),
        },
        default_timeout_sec: 10,
        max_concurrent: 2,
        max_tasks: 20,
        task_ttl: Duration::from_secs(60),
        idle_timeout: None,
        filter: CommandFilter::new(false, &[]).unwrap(),
        verbose: false,
    };
    let bind_err = bind_and_run(
        err_cfg,
        ShutdownSignal::new().unwrap(),
        Duration::from_secs(30),
        Logger::disabled(),
    )
    .unwrap_err();
    assert!(bind_err.contains("listen tcp"));
    drop(occupied);

    let ok_addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let ok_cfg = ServerConfig {
        configured_addr: ok_addr.to_string(),
        listen_addr: ok_addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
        instructions: DEFAULT_INSTRUCTIONS.into(),
        tool_description_appends: BTreeMap::new(),
        auth_token: None,
        shell: ShellCommand {
            bin: "/bin/sh".into(),
            flag: "-c".into(),
        },
        default_timeout_sec: 10,
        max_concurrent: 2,
        max_tasks: 20,
        task_ttl: Duration::from_secs(60),
        idle_timeout: Some(Duration::from_millis(30)),
        filter: CommandFilter::new(false, &[]).unwrap(),
        verbose: false,
    };
    let ok_res = bind_and_run(
        ok_cfg,
        ShutdownSignal::new().unwrap(),
        Duration::from_millis(20),
        Logger::disabled(),
    );
    assert!(ok_res.is_ok());
}

#[test]
fn test_bearer_auth_mcp_and_tcp_sse() {
    let secret = "top-secret-token";
    let (app, _tasks, _tx) = test_app_with_options("mcprun", false, Some(secret));

    // GET /health and OPTIONS /mcp remain unauthenticated
    assert_eq!(send_req(&app, "GET", "/health", vec![], "").status, 200);
    assert_eq!(send_req(&app, "OPTIONS", "/mcp", vec![], "").status, 204);

    let init_body = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}"#;

    // Missing, wrong, Basic, or bare Bearer Authorization -> 401 + WWW-Authenticate
    for auth in ["", "Bearer wrong", "Basic top-secret-token", "Bearer"] {
        let mut hdrs = vec![("Content-Type", "application/json")];
        if !auth.is_empty() {
            hdrs.push(("Authorization", auth));
        }
        let resp = send_req(&app, "POST", "/mcp", hdrs, init_body);
        assert_eq!(resp.status, 401, "auth={auth:?}");
        assert!(resp.header("WWW-Authenticate").contains("Bearer"));
    }

    // Valid case-insensitive "bearer <secret>" -> 200 + session id
    let ok_resp = send_req(
        &app,
        "POST",
        "/mcp",
        vec![
            ("Content-Type", "application/json"),
            ("Authorization", "bearer top-secret-token"),
        ],
        init_body,
    );
    assert_eq!(ok_resp.status, 200);
    let sid = ok_resp.header("Mcp-Session-Id").to_string();
    assert!(!sid.is_empty());

    // GET /mcp SSE handler without auth -> 401; with auth -> 200
    assert_eq!(
        send_req(&app, "GET", "/mcp", vec![("Accept", "text/event-stream")], "").status,
        401
    );
    assert_eq!(
        send_req(
            &app,
            "GET",
            "/mcp",
            vec![
                ("Accept", "text/event-stream"),
                ("Authorization", "Bearer top-secret-token"),
            ],
            "",
        )
        .status,
        200
    );

    // DELETE /mcp without auth -> 401; with auth -> 200
    assert_eq!(
        send_req(&app, "DELETE", "/mcp", vec![("Mcp-Session-Id", &sid)], "").status,
        401
    );
    assert_eq!(
        send_req(
            &app,
            "DELETE",
            "/mcp",
            vec![
                ("Mcp-Session-Id", &sid),
                ("Authorization", "Bearer top-secret-token"),
            ],
            "",
        )
        .status,
        200
    );

    // Real TCP server: SSE rejects missing/wrong token with 401 and accepts valid Bearer
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = ServerConfig {
        configured_addr: addr.to_string(),
        listen_addr: addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
        instructions: DEFAULT_INSTRUCTIONS.into(),
        tool_description_appends: BTreeMap::new(),
        auth_token: Some(secret.into()),
        shell: ShellCommand {
            bin: "/bin/sh".into(),
            flag: "-c".into(),
        },
        default_timeout_sec: 10,
        max_concurrent: 2,
        max_tasks: 20,
        task_ttl: Duration::from_secs(60),
        idle_timeout: None,
        filter: CommandFilter::new(false, &[]).unwrap(),
        verbose: false,
    };
    let shutdown = ShutdownSignal::new().unwrap();
    let srv_shutdown = shutdown.clone();
    let srv_handle = std::thread::spawn(move || {
        run_server_with_listener(
            cfg,
            listener,
            srv_shutdown,
            Duration::from_secs(30),
            Logger::disabled(),
        )
    });

    let mut unauth_sse = TcpStream::connect(addr).unwrap();
    unauth_sse
        .write_all(b"GET /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut unauth_buf = Vec::new();
    unauth_sse.read_to_end(&mut unauth_buf).unwrap();
    let unauth_str = String::from_utf8_lossy(&unauth_buf);
    assert!(unauth_str.contains("401 Unauthorized"), "{unauth_str}");
    assert!(unauth_str.contains("WWW-Authenticate: Bearer"), "{unauth_str}");

    let mut auth_sse = TcpStream::connect(addr).unwrap();
    auth_sse
        .set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    auth_sse
        .write_all(b"GET /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\nAuthorization: Bearer top-secret-token\r\n\r\n")
        .unwrap();
    let mut collected = String::new();
    let mut buf = [0u8; 1024];
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match auth_sse.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                collected.push_str(&String::from_utf8_lossy(&buf[..n]));
                if collected.contains(": connected\n\n") {
                    break;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => panic!("read sse error: {e}"),
        }
    }
    assert!(
        collected.contains("200 OK") && collected.contains(": connected\n\n"),
        "unexpected SSE response:\n{collected}"
    );
    drop(auth_sse);

    shutdown.trigger();
    assert!(srv_handle.join().unwrap().is_ok());
}

#[test]
fn test_graceful_shutdown_drains_inflight_http_and_sse() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = ServerConfig {
        configured_addr: addr.to_string(),
        listen_addr: addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
        instructions: DEFAULT_INSTRUCTIONS.into(),
        tool_description_appends: BTreeMap::new(),
        auth_token: None,
        shell: ShellCommand {
            bin: "/bin/sh".into(),
            flag: "-c".into(),
        },
        default_timeout_sec: 30,
        max_concurrent: 2,
        max_tasks: 20,
        task_ttl: Duration::from_secs(60),
        idle_timeout: None,
        filter: CommandFilter::new(false, &[]).unwrap(),
        verbose: false,
    };
    let shutdown = ShutdownSignal::new().unwrap();
    let srv_shutdown = shutdown.clone();
    let srv_handle = std::thread::spawn(move || {
        run_server_with_listener(
            cfg,
            listener,
            srv_shutdown,
            Duration::from_secs(30),
            Logger::disabled(),
        )
    });

    // 1. Open SSE stream and wait until connected
    let mut sse = TcpStream::connect(addr).unwrap();
    sse.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    sse.write_all(b"GET /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\n\r\n")
        .unwrap();
    let mut sse_head = String::new();
    let mut buf = [0u8; 1024];
    while !sse_head.contains(": connected\n\n") {
        let n = sse.read(&mut buf).unwrap();
        assert!(n > 0, "unexpected SSE EOF before connected");
        sse_head.push_str(&String::from_utf8_lossy(&buf[..n]));
    }

    // 2. Start an in-flight keep-alive POST /mcp running a slow command
    let post_handle = std::thread::spawn(move || {
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"run_command","arguments":{"command":"sleep 10","wait_sec":10}}}"#;
        let req = format!(
            "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{}",
            body.len(),
            body
        );
        client.write_all(req.as_bytes()).unwrap();
        let mut resp = Vec::new();
        client.read_to_end(&mut resp).unwrap();
        String::from_utf8_lossy(&resp).into_owned()
    });

    std::thread::sleep(Duration::from_millis(80));
    shutdown.trigger();

    let post_resp = post_handle.join().unwrap();
    assert!(
        post_resp.contains("200 OK") && post_resp.contains("cancelled"),
        "expected flushed 200 OK cancelled response, got:\n{post_resp}"
    );
    assert!(
        post_resp.contains("Connection: close"),
        "expected Connection: close on draining response, got:\n{post_resp}"
    );

    // SSE stream closes cleanly after shutdown
    let mut sse_rest = Vec::new();
    sse.read_to_end(&mut sse_rest).unwrap();

    assert!(srv_handle.join().unwrap().is_ok());
}

#[test]
fn test_default_bash_schema_instructions_and_multiline_script() {
    let shell = resolve_shell(None);
    if !shell.is_bash() {
        return;
    }
    let (app, _tasks, _tx) = test_app_with_shell("mcprun", false, None, shell);

    let (status, sid, init_body) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"test","version":"1.0"}}}"#,
    );
    assert_eq!(status, 200);
    let sid = sid.unwrap();
    assert_eq!(
        init_body["result"]["instructions"],
        "Host shell command execution outside the client sandbox."
    );

    let (status, _, list_body) = post_json_str(
        &app,
        Some(&sid),
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
    );
    assert_eq!(status, 200);
    let tools = list_body["result"]["tools"].as_array().unwrap();
    assert_eq!(tools[0]["name"], "run_command");
    let tool_desc = tools[0]["description"].as_str().unwrap();
    assert!(tool_desc.contains("bash -lc (3.2+)"));
    assert_eq!(
        tools[0]["inputSchema"]["properties"]["command"]["description"],
        "Command or script."
    );

    let script = "set -euo pipefail\narr=(alpha beta)\nif [[ \"${arr[1]}\" == \"beta\" ]]; then\n  echo \"bash-ok:${#arr[@]}\"\nfi";
    let call_req = JsonValue::object(vec![
        ("jsonrpc", JsonValue::Str("2.0".into())),
        ("id", JsonValue::Int(3)),
        ("method", JsonValue::Str("tools/call".into())),
        (
            "params",
            JsonValue::object(vec![
                ("name", JsonValue::Str("run_command".into())),
                (
                    "arguments",
                    JsonValue::object(vec![
                        ("command", JsonValue::Str(script.into())),
                        ("wait_sec", JsonValue::Int(10)),
                    ]),
                ),
            ]),
        ),
    ])
    .to_json_string();
    let (status, _, call_body) = post_json_str(&app, Some(&sid), &call_req);
    assert_eq!(status, 200);
    let (payload, is_err) = parse_tool_json(&call_body);
    assert!(!is_err, "unexpected tool error: {payload:?}");
    assert_eq!(payload["status"], "done");
    assert_eq!(payload["exit_code"], 0);
    assert!(
        payload["output_tail"]
            .as_str()
            .unwrap()
            .contains("bash-ok:2")
    );
}

#[test]
fn test_custom_and_appended_instructions_initialize() {
    let init_payload = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"test","version":"1.0"}}}"#;

    let app_append = make_app_from_cli(&[
        "--append-instructions",
        "Available CLI tools: rg, fd, jq.",
        "--append-instructions",
        "Use uv for Python.",
    ]);
    let (status, _, body) = post_json_str(&app_append, None, init_payload);
    assert_eq!(status, 200);
    assert_eq!(
        body["result"]["instructions"],
        format!("{DEFAULT_INSTRUCTIONS}\nAvailable CLI tools: rg, fd, jq.\nUse uv for Python.")
            .as_str()
    );

    let app_override = make_app_from_cli(&[
        "--instructions",
        "Run build and diagnostic commands on the host.",
        "--append-instructions",
        "Installed tools: cargo, gh, docker.",
    ]);
    let (status, _, body) = post_json_str(&app_override, None, init_payload);
    assert_eq!(status, 200);
    assert_eq!(
        body["result"]["instructions"],
        "Run build and diagnostic commands on the host.\nInstalled tools: cargo, gh, docker."
    );
}

#[test]
fn test_append_tool_description_in_tools_list() {
    let list_req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#;
    let base_app = make_app_from_cli(&[]);
    let (status, _, base_body) = post_json_str(&base_app, None, list_req);
    assert_eq!(status, 200);
    let base_tools = base_body["result"]["tools"].as_array().unwrap();
    let base_desc = base_tools[0]["description"].as_str().unwrap();

    let extra_app = make_app_from_cli(&[
        "--append-tool-description",
        "run_command=Available host CLI tools: rg, fd, jq.",
        "--append-tool-description=run_command=Set FOO=1 BAR=2 when running tests.",
        "--append-tool-description",
        "get_task_status=Poll every 5s.",
    ]);
    let (status, _, extra_body) = post_json_str(&extra_app, None, list_req);
    assert_eq!(status, 200);
    let extra_tools = extra_body["result"]["tools"].as_array().unwrap();
    assert_eq!(
        extra_tools[0]["description"].as_str().unwrap(),
        format!(
            "{base_desc}\nAvailable host CLI tools: rg, fd, jq.\nSet FOO=1 BAR=2 when running tests."
        )
    );
    assert_eq!(
        extra_tools[1]["description"].as_str().unwrap(),
        format!(
            "{}\nPoll every 5s.",
            base_tools[1]["description"].as_str().unwrap()
        )
    );
    for i in 2..4 {
        assert_eq!(extra_tools[i]["description"], base_tools[i]["description"]);
    }
}

const LIST_REQ: &str = r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#;
const INIT_REQ: &str = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}"#;

fn list_descriptions(app: &AppState, uri: &str, sid: Option<&str>) -> Vec<String> {
    let (status, _, bytes) = post_mcp_uri(app, uri, sid, LIST_REQ);
    assert_eq!(status, 200, "uri={uri}");
    parse_json(&bytes).unwrap()["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["description"].as_str().unwrap().to_string())
        .collect()
}

fn init_session(app: &AppState, uri: &str) -> String {
    let (status, sid, _) = post_mcp_uri(app, uri, None, INIT_REQ);
    assert_eq!(status, 200);
    sid.unwrap()
}

#[test]
fn test_query_param_append_tool_description() {
    let app = make_app_from_cli(&[]);
    let base = list_descriptions(&app, "/mcp", None);

    // 1. Stateless query appends only to the named tool and does not leak into later requests
    let d = list_descriptions(&app, "/mcp?run_command=Use+rg", None);
    assert_eq!(d[0], format!("{}\nUse rg", base[0]));
    assert_eq!(d[1..], base[1..]);
    assert_eq!(list_descriptions(&app, "/mcp", None), base);

    // 2. Multiple tools, repeated keys, encodings, unknown keys ignored
    let d = list_descriptions(
        &app,
        "/mcp?x=1&run_cmd=ignored&run_command=a%3Db%26c%2Bd&run_command=%E4%B8%AD%E6%96%87%0Aline2&list_tasks=Q",
        None,
    );
    assert_eq!(d[0], format!("{}\na=b&c+d\n中文\nline2", base[0]));
    assert_eq!(d[1], base[1]);
    assert_eq!(d[3], format!("{}\nQ", base[3]));

    // 3. Layering after CLI --append-tool-description: base, cli, query
    let cli_app = make_app_from_cli(&["--append-tool-description", "run_command=cli"]);
    let d = list_descriptions(&cli_app, "/mcp?run_command=query", None);
    assert!(d[0].ends_with("\ncli\nquery"), "{}", d[0]);

    // 4. Sessions: same URL on every request does not duplicate
    let sid = init_session(&app, "/mcp?run_command=HintA");
    let expected_a = format!("{}\nHintA", base[0]);
    assert_eq!(list_descriptions(&app, "/mcp?run_command=HintA", Some(&sid))[0], expected_a);
    // ...query dropped after initialize falls back to the session's value
    assert_eq!(list_descriptions(&app, "/mcp", Some(&sid))[0], expected_a);
    // ...a per-request query overrides only that tool
    let d = list_descriptions(&app, "/mcp?run_command=HintB", Some(&sid));
    assert_eq!(d[0], format!("{}\nHintB", base[0]));
    let d = list_descriptions(&app, "/mcp?get_task_status=Poll5s", Some(&sid));
    assert_eq!(d[0], expected_a);
    assert_eq!(d[1], format!("{}\nPoll5s", base[1]));
    assert_eq!(list_descriptions(&app, "/mcp", Some(&sid))[0], expected_a);

    // 5. Sessions are isolated from each other
    let alpha = init_session(&app, "/mcp?run_command=Alpha");
    let beta = init_session(&app, "/mcp?run_command=Beta");
    assert!(list_descriptions(&app, "/mcp", Some(&alpha))[0].ends_with("\nAlpha"));
    assert!(list_descriptions(&app, "/mcp", Some(&beta))[0].ends_with("\nBeta"));
    assert_eq!(list_descriptions(&app, "/mcp", None), base);

    // 6. Malformed percent-encoding -> 400 (but only for known keys' values)
    let d = list_descriptions(&app, "/mcp?x=%ZZ&note=100%&run_command=ok", None);
    assert_eq!(d[0], format!("{}\nok", base[0]));
    let (status, _, bytes) = post_mcp_uri(&app, "/mcp?run_command=%ZZ", None, LIST_REQ);
    assert_eq!(status, 400);
    assert!(parse_json(&bytes).unwrap()["error"].as_str().unwrap().contains("percent"));
}

#[test]
fn test_query_param_append_tool_description_over_tcp() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = ServerConfig::from_cli(Cli {
        addr: addr.to_string(),
        ..Cli::default()
    })
    .unwrap();
    let shutdown = ShutdownSignal::new().unwrap();
    let srv_shutdown = shutdown.clone();
    let srv = std::thread::spawn(move || {
        run_server_with_listener(cfg, listener, srv_shutdown, Duration::from_secs(30), Logger::disabled())
    });

    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let req = format!(
        "POST /mcp?run_command=From+TCP HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{LIST_REQ}",
        LIST_REQ.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    let tools = parse_json(body.as_bytes()).unwrap()["result"]["tools"].clone();
    let tools = tools.as_array().unwrap();
    assert_eq!(tools[0]["name"], "run_command");
    assert!(tools[0]["description"].as_str().unwrap().ends_with("\nFrom TCP"));
    assert!(!tools[1]["description"].as_str().unwrap().contains("From TCP"));

    shutdown.trigger();
    assert!(srv.join().unwrap().is_ok());
}
