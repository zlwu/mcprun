use crate::ansi::{Logger, format_duration_brief};
use crate::config::{generate_id, wait_watch_true};
use crate::mcp::{
    JsonRpcMessage, McpDispatcher, is_notification, rpc_error, validate_rpc_request,
};
use crate::task::TaskManager;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::header::{ALLOW, CACHE_CONTROL, CONNECTION, CONTENT_TYPE, HeaderMap, HeaderValue};
use axum::http::{Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use bytes::Bytes;
use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;

pub const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(30 * 60);
const MAX_POST_BODY_BYTES: usize = 10 * 1024 * 1024;
const MCP_SESSION_HEADER: &str = "Mcp-Session-Id";

#[derive(Debug, Clone)]
struct McpSession {
    last_seen: Instant,
}

pub struct SessionStore {
    ttl: Duration,
    sessions: Mutex<HashMap<String, McpSession>>,
}

impl SessionStore {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            sessions: Mutex::new(HashMap::new()),
        }
    }

    pub fn create(&self) -> String {
        let id = generate_id("mcp");
        let now = Instant::now();
        self.sessions
            .lock()
            .unwrap()
            .insert(id.clone(), McpSession { last_seen: now });
        id
    }

    pub fn touch(&self, id: &str) -> bool {
        let mut map = self.sessions.lock().unwrap();
        if let Some(sess) = map.get_mut(id) {
            sess.last_seen = Instant::now();
            true
        } else {
            false
        }
    }

    pub fn delete(&self, id: &str) -> bool {
        self.sessions.lock().unwrap().remove(id).is_some()
    }

    pub fn prune(&self, now: Instant) -> usize {
        if self.ttl.is_zero() {
            return 0;
        }
        let mut map = self.sessions.lock().unwrap();
        let before = map.len();
        map.retain(|_, sess| now.saturating_duration_since(sess.last_seen) < self.ttl);
        before.saturating_sub(map.len())
    }
}

pub struct AppState {
    pub dispatcher: Arc<McpDispatcher>,
    pub tasks: Arc<TaskManager>,
    pub sessions: Arc<SessionStore>,
    pub mcp_path: String,
    pub shutdown_rx: watch::Receiver<bool>,
    pub logger: Logger,
    pub verbose: bool,
}

#[derive(Serialize)]
struct ErrorResponse<'a> {
    error: &'a str,
}

pub fn build_router(state: Arc<AppState>) -> Router {
    let mcp_path = state.mcp_path.as_str();
    let mut router = Router::new().route(mcp_path, any(handle_mcp));
    if mcp_path != "/health" {
        router = router.route("/health", get(handle_health));
    }
    router
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            verbose_logging_middleware,
        ))
        .with_state(state)
}

async fn verbose_logging_middleware(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    if !state.verbose {
        return next.run(req).await;
    }

    let start = Instant::now();
    let method = req.method().clone();
    let uri = req.uri().to_string();
    let req_headers = format_safe_request_headers(req.headers());
    state.logger.log(&format!(
        "{}  {}  {}",
        state.logger.cyan("→ HTTP  "),
        state.logger.bold(&format!("{method} {uri}")),
        state.logger.dim(&req_headers)
    ));

    let resp = next.run(req).await;

    let mut resp_parts = vec![format!("status={}", resp.status().as_u16())];
    let sid = header_str(resp.headers(), MCP_SESSION_HEADER);
    if !sid.is_empty() {
        resp_parts.push(format!("session={sid}"));
    }
    let ct = header_str(resp.headers(), CONTENT_TYPE.as_str());
    if !ct.is_empty() {
        resp_parts.push(format!("ct={ct:?}"));
    }
    resp_parts.push(format_duration_brief(start.elapsed()));

    state.logger.log(&format!(
        "{}  {}  {}",
        state.logger.dim("← HTTP  "),
        state.logger.dim(&format!("{method} {uri}")),
        state.logger.dim(&resp_parts.join(" · "))
    ));

    resp
}

pub fn format_safe_request_headers(headers: &HeaderMap) -> String {
    let keys = [
        "Accept",
        "Content-Type",
        MCP_SESSION_HEADER,
        "Mcp-Protocol-Version",
        "User-Agent",
    ];
    let parts: Vec<String> = keys
        .iter()
        .filter_map(|&key| {
            let val = header_str(headers, key);
            (!val.is_empty()).then(|| format!("{key}={val:?}"))
        })
        .collect();
    if parts.is_empty() {
        "none".to_string()
    } else {
        parts.join(" ")
    }
}

async fn handle_health(State(state): State<Arc<AppState>>) -> Response {
    json_response(StatusCode::OK, &state.tasks.health().await)
}

async fn handle_mcp(State(state): State<Arc<AppState>>, req: Request) -> Response {
    state.tasks.touch_activity();

    match *req.method() {
        Method::OPTIONS => (
            StatusCode::NO_CONTENT,
            [(ALLOW, "GET, POST, DELETE, OPTIONS")],
        )
            .into_response(),
        Method::POST => handle_mcp_post(&state, req).await,
        Method::GET => handle_mcp_get_sse(&state, req.headers()),
        Method::DELETE => handle_mcp_delete(&state, req.headers()),
        _ => {
            let mut resp = json_response(
                StatusCode::METHOD_NOT_ALLOWED,
                &ErrorResponse {
                    error: "method not allowed",
                },
            );
            resp.headers_mut()
                .insert(ALLOW, HeaderValue::from_static("GET, POST, DELETE, OPTIONS"));
            resp
        }
    }
}

fn handle_mcp_delete(state: &AppState, headers: &HeaderMap) -> Response {
    let sid = header_str(headers, MCP_SESSION_HEADER);
    if sid.is_empty() || !state.sessions.delete(sid) {
        return json_response(
            StatusCode::NOT_FOUND,
            &ErrorResponse {
                error: "session not found",
            },
        );
    }
    json_response(
        StatusCode::OK,
        &serde_json::json!({ "status": "session_terminated" }),
    )
}

pub fn parse_rpc_payload(raw: &[u8]) -> Result<(Vec<JsonRpcMessage>, bool), Value> {
    let trimmed = trim_ascii_bytes(raw);
    if trimmed.is_empty() {
        return Err(rpc_error(None, -32700, "empty request body"));
    }
    if trimmed[0] == b'[' {
        let msgs: Vec<JsonRpcMessage> = serde_json::from_slice(trimmed)
            .map_err(|e| rpc_error(None, -32700, format!("parse error: {e}")))?;
        if msgs.is_empty() {
            return Err(rpc_error(None, -32600, "empty batch request"));
        }
        return Ok((msgs, true));
    }
    let single: JsonRpcMessage = serde_json::from_slice(trimmed)
        .map_err(|e| rpc_error(None, -32700, format!("parse error: {e}")))?;
    Ok((vec![single], false))
}

fn resolve_post_session(
    sessions: &SessionStore,
    headers: &HeaderMap,
    has_init: bool,
) -> Result<String, &'static str> {
    let req_sid = header_str(headers, MCP_SESSION_HEADER);
    if !req_sid.is_empty() && !has_init && !sessions.touch(req_sid) {
        return Err("unknown or terminated Mcp-Session-Id");
    }
    if has_init {
        Ok(sessions.create())
    } else {
        Ok(req_sid.to_string())
    }
}

async fn dispatch_rpc_messages(
    state: &AppState,
    messages: Vec<JsonRpcMessage>,
    session_id: &str,
) -> Vec<Value> {
    let mut responses = Vec::with_capacity(messages.len());
    let mut methods = Vec::with_capacity(messages.len());

    for msg in messages {
        let method_name = msg.method.clone().unwrap_or_default();
        if !method_name.is_empty() {
            methods.push(method_name.clone());
        }
        if let Err((code, err_msg)) = validate_rpc_request(&msg) {
            responses.push(rpc_error(msg.id, code, err_msg));
            continue;
        }
        if is_notification(&msg) {
            continue;
        }
        let resp = state.dispatcher.handle_request(msg).await;
        if state.verbose
            && method_name == "initialize"
            && let Some(res) = resp.get("result")
        {
            state.logger.log(&format!(
                "{}  protocol={} · serverInfo={}",
                state.logger.cyan("  ↳ init"),
                res.get("protocolVersion").unwrap_or(&Value::Null),
                res.get("serverInfo").unwrap_or(&Value::Null)
            ));
        }
        responses.push(resp);
    }

    if state.verbose && !methods.is_empty() {
        state.logger.log(&format!(
            "{}  methods=[{}] · session={:?}",
            state.logger.dim("  ↳ RPC "),
            methods.join(", "),
            session_id
        ));
    }
    responses
}

fn build_post_response(responses: Vec<Value>, is_batch: bool, session_id: &str) -> Response {
    let mut http_resp = if responses.is_empty() {
        StatusCode::ACCEPTED.into_response()
    } else if is_batch {
        json_response(StatusCode::OK, &responses)
    } else {
        json_response(StatusCode::OK, &responses[0])
    };

    if !session_id.is_empty()
        && let Ok(val) = HeaderValue::from_str(session_id)
    {
        http_resp.headers_mut().insert(MCP_SESSION_HEADER, val);
    }
    http_resp
}

async fn handle_mcp_post(state: &Arc<AppState>, req: Request) -> Response {
    let headers = req.headers().clone();
    let raw = match to_bytes(req.into_body(), MAX_POST_BODY_BYTES).await {
        Ok(b) => b,
        Err(e) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &rpc_error(None, -32700, format!("read body error: {e}")),
            );
        }
    };

    let (messages, is_batch) = match parse_rpc_payload(&raw) {
        Ok(parsed) => parsed,
        Err(err_val) => return json_response(StatusCode::BAD_REQUEST, &err_val),
    };

    let has_initialize = messages.iter().any(|m| {
        !is_notification(m)
            && validate_rpc_request(m).is_ok()
            && m.method.as_deref() == Some("initialize")
    });

    let resp_session_id = match resolve_post_session(&state.sessions, &headers, has_initialize) {
        Ok(sid) => sid,
        Err(msg) => return json_response(StatusCode::NOT_FOUND, &ErrorResponse { error: msg }),
    };

    let responses = dispatch_rpc_messages(state, messages, &resp_session_id).await;
    build_post_response(responses, is_batch, &resp_session_id)
}

fn accepts_event_stream(accept: &str) -> bool {
    let lower = accept.trim().to_ascii_lowercase();
    lower.is_empty()
        || lower.contains("text/event-stream")
        || lower.contains("*/*")
        || lower.contains("text/*")
}

fn handle_mcp_get_sse(state: &Arc<AppState>, headers: &HeaderMap) -> Response {
    if !accepts_event_stream(header_str(headers, "Accept")) {
        return json_response(
            StatusCode::NOT_ACCEPTABLE,
            &ErrorResponse {
                error: "client must accept text/event-stream",
            },
        );
    }

    let req_session_id = header_str(headers, MCP_SESSION_HEADER).to_string();
    if !req_session_id.is_empty() && !state.sessions.touch(&req_session_id) {
        return json_response(
            StatusCode::NOT_FOUND,
            &ErrorResponse {
                error: "unknown or terminated Mcp-Session-Id",
            },
        );
    }

    let (tx, rx) = mpsc::channel::<Result<Bytes, Infallible>>(16);
    let sessions = Arc::clone(&state.sessions);
    let mut shutdown_rx = state.shutdown_rx.clone();
    let sid_clone = req_session_id.clone();

    tokio::spawn(async move {
        if tx
            .send(Ok(Bytes::from_static(b": connected\n\n")))
            .await
            .is_err()
        {
            return;
        }
        let mut ticker = tokio::time::interval(Duration::from_secs(25));
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = wait_watch_true(&mut shutdown_rx) => break,
                _ = ticker.tick() => {
                    if !sid_clone.is_empty() && !sessions.touch(&sid_clone) {
                        break;
                    }
                    if tx.send(Ok(Bytes::from_static(b": keepalive\n\n"))).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    let stream = ReceiverStream::new(rx);
    let mut resp = Response::new(Body::from_stream(stream));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    resp.headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    resp.headers_mut()
        .insert(CONNECTION, HeaderValue::from_static("keep-alive"));
    if !req_session_id.is_empty()
        && let Ok(val) = HeaderValue::from_str(&req_session_id)
    {
        resp.headers_mut().insert(MCP_SESSION_HEADER, val);
    }
    resp
}

fn header_str<'a>(headers: &'a HeaderMap, key: &str) -> &'a str {
    headers
        .get(key)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("")
}

fn trim_ascii_bytes(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map_or(start, |i| i + 1);
    &bytes[start..end]
}

fn json_response<T: Serialize>(status: StatusCode, payload: &T) -> Response {
    match serde_json::to_vec(payload) {
        Ok(bytes) => {
            let mut resp = Response::new(Body::from(bytes));
            *resp.status_mut() = status;
            resp.headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            resp
        }
        Err(e) => {
            let mut resp = Response::new(Body::from(format!("{{\"error\":{:?}}}", e.to_string())));
            *resp.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            resp.headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            resp
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_session_store_prune() {
        let store = SessionStore::new(Duration::from_millis(50));
        let s1 = store.create();
        std::thread::sleep(Duration::from_millis(70));
        let s2 = store.create();

        let pruned = store.prune(Instant::now());
        assert_eq!(pruned, 1);
        assert!(!store.touch(&s1));
        assert!(store.touch(&s2));

        let no_ttl = SessionStore::new(Duration::ZERO);
        let s3 = no_ttl.create();
        assert_eq!(no_ttl.prune(Instant::now()), 0);
        assert!(no_ttl.touch(&s3));
    }

    #[test]
    fn test_format_safe_request_headers() {
        let empty = HeaderMap::new();
        assert_eq!(format_safe_request_headers(&empty), "none");

        let mut headers = HeaderMap::new();
        headers.insert("Accept", HeaderValue::from_static("application/json"));
        headers.insert("Authorization", HeaderValue::from_static("Bearer secret"));
        headers.insert(MCP_SESSION_HEADER, HeaderValue::from_static("mcp-123"));
        let formatted = format_safe_request_headers(&headers);
        assert!(formatted.contains("Accept=\"application/json\""));
        assert!(formatted.contains("Mcp-Session-Id=\"mcp-123\""));
        assert!(!formatted.contains("secret"));
    }

    #[test]
    fn test_parse_rpc_payload() {
        assert_eq!(parse_rpc_payload(b"   ").unwrap_err()["error"]["code"], -32700);
        assert_eq!(parse_rpc_payload(b"[]").unwrap_err()["error"]["code"], -32600);
        assert_eq!(
            parse_rpc_payload(b"[{bad}]").unwrap_err()["error"]["code"],
            -32700
        );
        let (msgs, is_batch) = parse_rpc_payload(b"[{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}]").unwrap();
        assert!(is_batch);
        assert_eq!(msgs.len(), 1);
    }
}
