use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use mcprun::ansi::Logger;
use mcprun::config::{ServerConfig, ShellCommand};
use mcprun::http::{AppState, DEFAULT_SESSION_TTL, SessionStore, build_router};
use mcprun::json::{JsonValue, parse_json};
use mcprun::mcp::McpDispatcher;
use mcprun::safety::CommandFilter;
use mcprun::server::{bind_and_run, run_server_with_listener};
use mcprun::task::{TaskConfig, TaskManager};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tower::ServiceExt;

fn test_app_with_verbose(
    server_name: &str,
    verbose: bool,
) -> (Router, Arc<TaskManager>, watch::Sender<bool>) {
    let filter = CommandFilter::new(false, &[]).unwrap();
    let tasks = Arc::new(TaskManager::new(TaskConfig {
        shell: ShellCommand {
            bin: "/bin/sh".to_string(),
            flag: "-c".to_string(),
        },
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
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let state = Arc::new(AppState {
        dispatcher,
        tasks: Arc::clone(&tasks),
        sessions,
        mcp_path: "/mcp".to_string(),
        shutdown_rx,
        logger: Logger::disabled(),
        verbose,
    });
    (build_router(state), tasks, shutdown_tx)
}

fn test_app(server_name: &str) -> (Router, Arc<TaskManager>, watch::Sender<bool>) {
    test_app_with_verbose(server_name, false)
}

async fn post_mcp(
    app: &Router,
    session_id: Option<&str>,
    body: &str,
) -> (StatusCode, Option<String>, Vec<u8>) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream");
    if let Some(sid) = session_id {
        builder = builder.header("Mcp-Session-Id", sid);
    }
    let req = builder.body(Body::from(body.to_owned())).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let sid_out = resp
        .headers()
        .get("Mcp-Session-Id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let bytes = resp.into_body().collect().await.unwrap().to_bytes().to_vec();
    (status, sid_out, bytes)
}

async fn post_json_str(
    app: &Router,
    session_id: Option<&str>,
    body: &str,
) -> (StatusCode, Option<String>, JsonValue) {
    let (status, sid_out, bytes) = post_mcp(app, session_id, body).await;
    let val = if bytes.is_empty() {
        JsonValue::Null
    } else {
        parse_json(&bytes).unwrap()
    };
    (status, sid_out, val)
}

fn parse_tool_json(resp: &JsonValue) -> (JsonValue, bool) {
    let result = &resp["result"];
    let is_err = result["isError"].as_bool().unwrap_or(false);
    let text = result["content"][0]["text"].as_str().unwrap_or("");
    let parsed =
        parse_json(text.as_bytes()).unwrap_or_else(|_| JsonValue::Str(text.to_string()));
    (parsed, is_err)
}

#[tokio::test]
async fn test_mcp_lifecycle_batch_and_errors() {
    let (app, _tasks, _tx) = test_app_with_verbose("CustomMcprun", true);

    // 0. initialize notification MUST NOT create/leak a session
    let (status, init_notif_sid, bytes) = post_mcp(
        &app,
        None,
        r#"{"jsonrpc":"2.0","method":"initialize"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(init_notif_sid.is_none());
    assert!(bytes.is_empty());

    // 1. initialize
    let (status, sid, body) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"test-client","version":"1.0"}}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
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
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(bytes.is_empty());

    // 3. ping
    let (status, _, body) = post_json_str(
        &app,
        Some(&sid),
        r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"], JsonValue::Object(vec![]));

    // 4. tools/list -> exact 4 tools, readOnlyHint=true, no lock_mode
    let (status, _, body) = post_json_str(
        &app,
        Some(&sid),
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let tools = body["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec!["run_cmd", "get_task_status", "cancel_task", "list_tasks"]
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
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let arr = batch_body.as_array().unwrap();
    assert_eq!(arr.len(), 3);
    assert_eq!(arr[0]["id"], 10);
    assert_eq!(arr[1]["id"], 11);
    assert_eq!(arr[1]["error"]["code"], -32601);
    assert_eq!(arr[2]["error"]["code"], -32600);

    // 6. Error codes: -32700, -32600, -32602
    let (status, _, bytes) = post_mcp(&app, Some(&sid), "{bad json").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let v = parse_json(&bytes).unwrap();
    assert_eq!(v["error"]["code"], -32700);

    let (status, _, v) = post_json_str(&app, Some(&sid), "[]").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v["error"]["code"], -32600);

    let (status, _, v) = post_json_str(&app, Some(&sid), "{}").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["error"]["code"], -32600);

    let (status, _, v) = post_json_str(
        &app,
        Some(&sid),
        r#"{"jsonrpc":"2.0","id":12,"method":"tools/call","params":123}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["error"]["code"], -32602);

    // 7. DELETE session -> 200, subsequent call -> 404, DELETE again -> 404
    let del_req = Request::builder()
        .method(Method::DELETE)
        .uri("/mcp")
        .header("Mcp-Session-Id", &sid)
        .body(Body::empty())
        .unwrap();
    let del_resp = app.clone().oneshot(del_req).await.unwrap();
    assert_eq!(del_resp.status(), StatusCode::OK);

    let del_again = Request::builder()
        .method(Method::DELETE)
        .uri("/mcp")
        .header("Mcp-Session-Id", &sid)
        .body(Body::empty())
        .unwrap();
    assert_eq!(app.clone().oneshot(del_again).await.unwrap().status(), StatusCode::NOT_FOUND);

    let (status, _, _) = post_json_str(
        &app,
        Some(&sid),
        r#"{"jsonrpc":"2.0","id":13,"method":"ping"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_run_cmd_sync_async_cancel_list_and_filter() {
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
                ("name", JsonValue::Str("run_cmd".into())),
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
    let (_, _, resp) = post_json_str(&app, None, &req_body).await;
    let (out, is_err) = parse_tool_json(&resp);
    assert!(!is_err, "unexpected error: {out:?}");
    assert_eq!(out["status"], "done");
    assert_eq!(out["exit_code"], 0);
    assert_eq!(out["truncated"], false);
    assert!(out.get("agent").is_none());
    assert!(out.get("log_path").is_none());
    let tail = out["output_tail"].as_str().unwrap();
    assert!(tail.contains("ok-out"), "tail={tail}");
    assert!(tail.contains("ok-err"), "tail={tail}");
    let canon_tmp = std::fs::canonicalize(&tmp_dir).unwrap();
    assert!(tail.contains(canon_tmp.to_string_lossy().as_ref()), "tail={tail}");
    let _ = std::fs::remove_dir_all(&tmp_dir);

    // 2. Slow command: wait_sec=0 returns immediately, then get_task_status(wait_sec=5) wakes up early
    let (_, _, resp) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"run_cmd","arguments":{"command":"sleep 0.4; echo slow-done","wait_sec":0}}}"#,
    )
    .await;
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
    let (_, _, poll_resp) = post_json_str(&app, None, &poll_body).await;
    let (polled, is_err) = parse_tool_json(&poll_resp);
    assert!(!is_err);
    assert_eq!(polled["status"], "done");
    assert_eq!(polled["exit_code"], 0);
    assert!(polled["output_tail"].as_str().unwrap().contains("slow-done"));

    // 3. Cancel long-running process group
    let (_, _, resp) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"run_cmd","arguments":{"command":"sleep 30","wait_sec":0}}}"#,
    )
    .await;
    let (long_out, _) = parse_tool_json(&resp);
    let cancel_id = long_out["task_id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(80)).await;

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
    let (_, _, cancel_resp) = post_json_str(&app, None, &cancel_body).await;
    let (cancel_out, is_err) = parse_tool_json(&cancel_resp);
    assert!(!is_err);
    assert_eq!(cancel_out["status"], "cancelled");

    // Cancelling already-terminal task reports terminal state
    let (_, _, cancel_again) = post_json_str(&app, None, &cancel_body).await;
    let (again_out, is_err) = parse_tool_json(&cancel_again);
    assert!(!is_err);
    assert_eq!(again_out["message"], "task already in terminal state");

    // 4. list_tasks filter and limit
    let (_, _, list_resp) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"list_tasks","arguments":{"status":"done","limit":1}}}"#,
    )
    .await;
    let (list_out, is_err) = parse_tool_json(&list_resp);
    assert!(!is_err);
    let listed = list_out["tasks"].as_array().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["status"], "done");

    // 5. Dangerous command rejected
    let (_, _, danger_resp) = post_json_str(
        &app,
        None,
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"run_cmd","arguments":{"command":"rm -rf /"}}}"#,
    )
    .await;
    let (danger_out, is_err) = parse_tool_json(&danger_resp);
    assert!(is_err);
    assert!(danger_out.as_str().unwrap().contains("blocked"));
}

#[tokio::test]
async fn test_ring_buffer_truncation_via_run_cmd() {
    let (app, _tasks, _tx) = test_app("mcprun");
    // Emit >300 KiB so the 256 KiB ring buffer truncates older lines.
    let body = JsonValue::object(vec![
        ("jsonrpc", JsonValue::Str("2.0".into())),
        ("id", JsonValue::Int(1)),
        ("method", JsonValue::Str("tools/call".into())),
        (
            "params",
            JsonValue::object(vec![
                ("name", JsonValue::Str("run_cmd".into())),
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
    let (_, _, resp) = post_json_str(&app, None, &body).await;
    let (out, is_err) = parse_tool_json(&resp);
    assert!(!is_err, "err={out:?}");
    assert_eq!(out["status"], "done");
    assert_eq!(out["truncated"], true);
    let tail = out["output_tail"].as_str().unwrap();
    let lines: Vec<&str> = tail.lines().collect();
    assert_eq!(lines.len(), 5);
    assert!(lines[4].starts_with("line-06000-"), "last line={}", lines[4]);
}

#[tokio::test]
async fn test_http_options_405_health_and_sse_over_tcp() {
    let (app, _tasks, shutdown_tx) = test_app("mcprun");

    // OPTIONS -> 204
    let opt_req = Request::builder()
        .method(Method::OPTIONS)
        .uri("/mcp")
        .body(Body::empty())
        .unwrap();
    let opt_resp = app.clone().oneshot(opt_req).await.unwrap();
    assert_eq!(opt_resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        opt_resp.headers().get("Allow").unwrap().to_str().unwrap(),
        "GET, POST, DELETE, OPTIONS"
    );

    // PUT -> 405 Method Not Allowed
    let put_req = Request::builder()
        .method(Method::PUT)
        .uri("/mcp")
        .body(Body::empty())
        .unwrap();
    let put_resp = app.clone().oneshot(put_req).await.unwrap();
    assert_eq!(put_resp.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        put_resp.headers().get("Allow").unwrap().to_str().unwrap(),
        "GET, POST, DELETE, OPTIONS"
    );

    // GET /health -> 200
    let health_req = Request::builder()
        .method(Method::GET)
        .uri("/health")
        .body(Body::empty())
        .unwrap();
    let health_resp = app.clone().oneshot(health_req).await.unwrap();
    assert_eq!(health_resp.status(), StatusCode::OK);
    let hbytes = health_resp.into_body().collect().await.unwrap().to_bytes();
    let hval = parse_json(&hbytes).unwrap();
    assert_eq!(hval["status"], "ok");

    // GET /mcp with Accept: application/json -> 406
    let bad_get = Request::builder()
        .method(Method::GET)
        .uri("/mcp")
        .header("Accept", "application/json")
        .body(Body::empty())
        .unwrap();
    let bad_resp = app.clone().oneshot(bad_get).await.unwrap();
    assert_eq!(bad_resp.status(), StatusCode::NOT_ACCEPTABLE);

    // GET /mcp with unknown Mcp-Session-Id -> 404
    let unknown_sse = Request::builder()
        .method(Method::GET)
        .uri("/mcp")
        .header("Accept", "text/event-stream")
        .header("Mcp-Session-Id", "mcp-does-not-exist")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(unknown_sse).await.unwrap().status(),
        StatusCode::NOT_FOUND
    );

    // Real TCP SSE stream check
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut srv_rx = shutdown_tx.subscribe();
    let srv_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = srv_rx.wait_for(|&s| s).await;
            })
            .await;
    });

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\n\r\n")
        .await
        .unwrap();

    let mut buf = [0u8; 1024];
    let mut collected = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), stream.read(&mut buf)).await {
            Ok(Ok(0)) | Err(_) => break,
            Ok(Ok(n)) => {
                collected.push_str(&String::from_utf8_lossy(&buf[..n]));
                if collected.contains(": connected\n\n") {
                    break;
                }
            }
            Ok(Err(e)) => panic!("read sse error: {e}"),
        }
    }
    assert!(
        collected.contains("200 OK") && collected.contains(": connected\n\n"),
        "unexpected SSE response:\n{collected}"
    );

    drop(stream);
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), srv_handle).await;
}

#[tokio::test]
async fn test_server_graceful_shutdown_and_idle_timeout() {
    // 1. Idle auto-shutdown
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen_addr = listener.local_addr().unwrap();
    let cfg = ServerConfig {
        configured_addr: listen_addr.to_string(),
        listen_addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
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
    let (shutdown_tx, _) = watch::channel(false);
    let res = tokio::time::timeout(
        Duration::from_secs(3),
        run_server_with_listener(
            cfg,
            listener,
            shutdown_tx,
            Duration::from_millis(20),
            Logger::disabled(),
        ),
    )
    .await
    .expect("idle server did not shut down in time");
    assert!(res.is_ok());

    // 2. Graceful shutdown cancels active command and stops accepting promptly
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen_addr = listener.local_addr().unwrap();
    let cfg = ServerConfig {
        configured_addr: listen_addr.to_string(),
        listen_addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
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
    let (shutdown_tx, _) = watch::channel(false);
    let srv_tx = shutdown_tx.clone();
    let srv_handle = tokio::spawn(async move {
        run_server_with_listener(
            cfg,
            listener,
            srv_tx,
            Duration::from_secs(30),
            Logger::disabled(),
        )
        .await
    });

    // Launch a long-running task via raw HTTP POST
    let mut stream = TcpStream::connect(listen_addr).await.unwrap();
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"run_cmd","arguments":{"command":"sleep 30","wait_sec":0}}}"#;
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut resp_buf = Vec::new();
    stream.read_to_end(&mut resp_buf).await.unwrap();
    let resp_str = String::from_utf8_lossy(&resp_buf);
    assert!(resp_str.contains("200 OK") && resp_str.contains("task-"), "{resp_str}");

    tokio::time::sleep(Duration::from_millis(60)).await;
    let _ = shutdown_tx.send(true);
    let srv_res = tokio::time::timeout(Duration::from_secs(3), srv_handle)
        .await
        .expect("server did not exit promptly on shutdown")
        .unwrap();
    assert!(srv_res.is_ok());

    // 3. bind_and_run succeeds with ephemeral port and fails when port is already bound
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let occ_addr = occupied.local_addr().unwrap();
    let err_cfg = ServerConfig {
        configured_addr: occ_addr.to_string(),
        listen_addr: occ_addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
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
    let (err_tx, _) = watch::channel(false);
    let bind_err = bind_and_run(err_cfg, err_tx, Duration::from_secs(30), Logger::disabled())
        .await
        .unwrap_err();
    assert!(bind_err.contains("listen tcp"));
    drop(occupied);

    let ok_addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let ok_cfg = ServerConfig {
        configured_addr: ok_addr.to_string(),
        listen_addr: ok_addr,
        mcp_path: "/mcp".into(),
        server_name: "mcprun".into(),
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
    let (ok_tx, _) = watch::channel(false);
    let ok_res = tokio::time::timeout(
        Duration::from_secs(3),
        bind_and_run(ok_cfg, ok_tx, Duration::from_millis(20), Logger::disabled()),
    )
    .await
    .unwrap();
    assert!(ok_res.is_ok());
}
