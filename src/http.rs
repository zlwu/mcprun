use crate::ansi::{Logger, format_duration_brief};
use crate::config::generate_id;
use crate::json::{JsonValue, parse_json};
use crate::mcp::{
    JsonRpcMessage, McpDispatcher, is_notification, rpc_error, validate_rpc_request,
};
use crate::sync::{PollOutcome, ShutdownSignal, is_tcp_peer_closed, poll_fd_or_wake};
use crate::task::TaskManager;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::io::AsRawFd;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(30 * 60);
const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_POST_BODY_BYTES: usize = 10 * 1024 * 1024;
const MCP_SESSION_HEADER: &str = "Mcp-Session-Id";
const ALLOW_METHODS: &str = "GET, POST, DELETE, OPTIONS";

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
    pub auth_token: Option<String>,
    pub shutdown: ShutdownSignal,
    pub logger: Logger,
    pub verbose: bool,
}

#[derive(Debug, Clone)]
pub struct HttpRequest {
    pub method: String,
    pub uri: String,
    pub path: String,
    pub version: u8,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpRequest {
    pub fn new(method: &str, uri: &str, headers: Vec<(String, String)>, body: Vec<u8>) -> Self {
        let path = uri.split('?').next().unwrap_or(uri).to_string();
        Self {
            method: method.to_string(),
            uri: uri.to_string(),
            path,
            version: 1,
            headers,
            body,
        }
    }

    pub fn header(&self, key: &str) -> &str {
        header_lookup(&self.headers, key)
    }
}

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub reason: &'static str,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn empty(status: u16, reason: &'static str) -> Self {
        Self {
            status,
            reason,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    pub fn json(status: u16, reason: &'static str, payload: &JsonValue) -> Self {
        Self {
            status,
            reason,
            headers: vec![("Content-Type".to_string(), "application/json".to_string())],
            body: payload.to_json_string().into_bytes(),
        }
    }

    pub fn with_header(mut self, key: &str, val: impl Into<String>) -> Self {
        self.headers.push((key.to_string(), val.into()));
        self
    }

    pub fn header(&self, key: &str) -> &str {
        header_lookup(&self.headers, key)
    }
}

fn header_lookup<'a>(headers: &'a [(String, String)], key: &str) -> &'a str {
    headers
        .iter()
        .rev()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v.trim())
        .unwrap_or("")
}

fn error_json(msg: &str) -> JsonValue {
    JsonValue::object(vec![("error", JsonValue::Str(msg.to_string()))])
}

pub fn handle_http_request(state: &AppState, req: HttpRequest) -> HttpResponse {
    if !state.verbose {
        return route_request(state, req);
    }
    let start = Instant::now();
    let method = req.method.clone();
    let uri = req.uri.clone();
    log_verbose_request(state, &method, &uri, &req.headers);
    let resp = route_request(state, req);
    log_verbose_response(state, &method, &uri, &resp, start.elapsed());
    resp
}

fn log_verbose_request(state: &AppState, method: &str, uri: &str, headers: &[(String, String)]) {
    let req_headers = format_safe_request_headers(headers);
    state.logger.log_event(
        &state.logger.cyan("→ HTTP  "),
        &format!("{method} {uri}"),
        None,
        &state.logger.dim(&req_headers),
    );
}

fn log_verbose_response(
    state: &AppState,
    method: &str,
    uri: &str,
    resp: &HttpResponse,
    elapsed: Duration,
) {
    let mut parts = vec![format!("status={}", resp.status)];
    let sid = resp.header(MCP_SESSION_HEADER);
    if !sid.is_empty() {
        parts.push(format!("session={sid}"));
    }
    let ct = resp.header("Content-Type");
    if !ct.is_empty() {
        parts.push(format!("ct={ct:?}"));
    }
    parts.push(format_duration_brief(elapsed));
    state.logger.log_event(
        &state.logger.dim("← HTTP  "),
        &format!("{method} {uri}"),
        None,
        &state.logger.dim(&parts.join(" · ")),
    );
}

fn route_request(state: &AppState, req: HttpRequest) -> HttpResponse {
    if req.path == state.mcp_path {
        return handle_mcp(state, req);
    }
    if req.path == "/health" && req.method == "GET" {
        return HttpResponse::json(200, "OK", &state.tasks.health().to_json());
    }
    HttpResponse::json(404, "Not Found", &error_json("not found"))
}

pub fn format_safe_request_headers(headers: &[(String, String)]) -> String {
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
            let val = header_lookup(headers, key);
            (!val.is_empty()).then(|| format!("{key}={val:?}"))
        })
        .collect();
    if parts.is_empty() {
        "none".to_string()
    } else {
        parts.join(" ")
    }
}

fn handle_mcp_get(state: &AppState, req: &HttpRequest) -> HttpResponse {
    match validate_sse_request(state, req) {
        Ok(sid) => {
            let mut resp = HttpResponse::empty(200, "OK")
                .with_header("Content-Type", "text/event-stream")
                .with_header("Cache-Control", "no-cache")
                .with_header("Connection", "keep-alive");
            if !sid.is_empty() {
                resp = resp.with_header(MCP_SESSION_HEADER, sid);
            }
            resp.body = b": connected\n\n".to_vec();
            resp
        }
        Err(resp) => resp,
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= usize::from(x ^ y);
    }
    std::hint::black_box(diff) == 0
}

fn is_authorized(expected: Option<&str>, headers: &[(String, String)]) -> bool {
    let Some(secret) = expected else {
        return true;
    };
    let raw = header_lookup(headers, "Authorization");
    let Some((scheme, token)) = raw.split_once(' ') else {
        return false;
    };
    scheme.eq_ignore_ascii_case("Bearer")
        && constant_time_eq(token.trim().as_bytes(), secret.as_bytes())
}

fn check_mcp_auth(state: &AppState, headers: &[(String, String)]) -> Result<(), HttpResponse> {
    if is_authorized(state.auth_token.as_deref(), headers) {
        return Ok(());
    }
    Err(
        HttpResponse::json(
            401,
            "Unauthorized",
            &error_json("unauthorized: missing or invalid bearer token"),
        )
        .with_header("WWW-Authenticate", r#"Bearer realm="mcprun""#),
    )
}

fn handle_mcp(state: &AppState, req: HttpRequest) -> HttpResponse {
    if req.method != "OPTIONS"
        && let Err(resp) = check_mcp_auth(state, &req.headers)
    {
        return resp;
    }
    state.tasks.touch_activity();

    match req.method.as_str() {
        "OPTIONS" => HttpResponse::empty(204, "No Content").with_header("Allow", ALLOW_METHODS),
        "POST" => handle_mcp_post(state, req),
        "GET" => handle_mcp_get(state, &req),
        "DELETE" => handle_mcp_delete(state, &req.headers),
        _ => HttpResponse::json(405, "Method Not Allowed", &error_json("method not allowed"))
            .with_header("Allow", ALLOW_METHODS),
    }
}

fn handle_mcp_delete(state: &AppState, headers: &[(String, String)]) -> HttpResponse {
    let sid = header_lookup(headers, MCP_SESSION_HEADER);
    if sid.is_empty() || !state.sessions.delete(sid) {
        return HttpResponse::json(404, "Not Found", &error_json("session not found"));
    }
    HttpResponse::json(
        200,
        "OK",
        &JsonValue::object(vec![(
            "status",
            JsonValue::Str("session_terminated".to_string()),
        )]),
    )
}

pub fn parse_rpc_payload(raw: &[u8]) -> Result<(Vec<JsonRpcMessage>, bool), JsonValue> {
    let trimmed = trim_ascii_bytes(raw);
    if trimmed.is_empty() {
        return Err(rpc_error(None, -32700, "empty request body"));
    }
    let val = parse_json(trimmed)
        .map_err(|e| rpc_error(None, -32700, format!("parse error: {e}")))?;
    if trimmed[0] == b'[' {
        let JsonValue::Array(items) = val else {
            return Err(rpc_error(None, -32700, "expected JSON array"));
        };
        if items.is_empty() {
            return Err(rpc_error(None, -32600, "empty batch request"));
        }
        let mut msgs = Vec::with_capacity(items.len());
        for item in items {
            let msg = JsonRpcMessage::from_json(item)
                .map_err(|e| rpc_error(None, -32700, format!("parse error: {e}")))?;
            msgs.push(msg);
        }
        return Ok((msgs, true));
    }
    let single = JsonRpcMessage::from_json(val)
        .map_err(|e| rpc_error(None, -32700, format!("parse error: {e}")))?;
    Ok((vec![single], false))
}

fn resolve_post_session(
    sessions: &SessionStore,
    headers: &[(String, String)],
    has_init: bool,
) -> Result<String, &'static str> {
    let req_sid = header_lookup(headers, MCP_SESSION_HEADER);
    if !req_sid.is_empty() && !has_init && !sessions.touch(req_sid) {
        return Err("unknown or terminated Mcp-Session-Id");
    }
    if has_init {
        Ok(sessions.create())
    } else {
        Ok(req_sid.to_string())
    }
}

fn dispatch_rpc_messages(
    state: &AppState,
    messages: Vec<JsonRpcMessage>,
    session_id: &str,
) -> Vec<JsonValue> {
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
        let resp = state.dispatcher.handle_request(msg);
        if state.verbose
            && method_name == "initialize"
            && let Some(res) = resp.get("result")
        {
            state.logger.log_event(
                &state.logger.cyan("  ↳ init"),
                "initialize",
                None,
                &state.logger.dim(&format!(
                    "protocol={} · serverInfo={}",
                    res.get("protocolVersion")
                        .map_or_else(|| "null".to_string(), JsonValue::to_json_string),
                    res.get("serverInfo")
                        .map_or_else(|| "null".to_string(), JsonValue::to_json_string)
                )),
            );
        }
        responses.push(resp);
    }

    if state.verbose && !methods.is_empty() {
        state.logger.log_event(
            &state.logger.dim("  ↳ RPC "),
            &methods.join(","),
            None,
            &state.logger.dim(&format!("session={session_id:?}")),
        );
    }
    responses
}

fn build_post_response(responses: Vec<JsonValue>, is_batch: bool, session_id: &str) -> HttpResponse {
    let mut http_resp = if responses.is_empty() {
        HttpResponse::empty(202, "Accepted")
    } else if is_batch {
        HttpResponse::json(200, "OK", &JsonValue::Array(responses))
    } else {
        HttpResponse::json(200, "OK", &responses[0])
    };

    if !session_id.is_empty() {
        http_resp = http_resp.with_header(MCP_SESSION_HEADER, session_id);
    }
    http_resp
}

fn handle_mcp_post(state: &AppState, req: HttpRequest) -> HttpResponse {
    let (messages, is_batch) = match parse_rpc_payload(&req.body) {
        Ok(parsed) => parsed,
        Err(err_val) => return HttpResponse::json(400, "Bad Request", &err_val),
    };

    let has_initialize = messages.iter().any(|m| {
        !is_notification(m)
            && validate_rpc_request(m).is_ok()
            && m.method.as_deref() == Some("initialize")
    });

    let resp_session_id = match resolve_post_session(&state.sessions, &req.headers, has_initialize) {
        Ok(sid) => sid,
        Err(msg) => return HttpResponse::json(404, "Not Found", &error_json(msg)),
    };

    let responses = dispatch_rpc_messages(state, messages, &resp_session_id);
    build_post_response(responses, is_batch, &resp_session_id)
}

fn accepts_event_stream(accept: &str) -> bool {
    let lower = accept.trim().to_ascii_lowercase();
    lower.is_empty()
        || lower.contains("text/event-stream")
        || lower.contains("*/*")
        || lower.contains("text/*")
}

fn validate_sse_request(state: &AppState, req: &HttpRequest) -> Result<String, HttpResponse> {
    check_mcp_auth(state, &req.headers)?;
    if !accepts_event_stream(req.header("Accept")) {
        return Err(HttpResponse::json(
            406,
            "Not Acceptable",
            &error_json("client must accept text/event-stream"),
        ));
    }
    let req_session_id = req.header(MCP_SESSION_HEADER).to_string();
    if !req_session_id.is_empty() && !state.sessions.touch(&req_session_id) {
        return Err(HttpResponse::json(
            404,
            "Not Found",
            &error_json("unknown or terminated Mcp-Session-Id"),
        ));
    }
    Ok(req_session_id)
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

#[derive(Debug)]
pub enum HttpReadError {
    HeadTooLarge,
    BodyTooLarge,
    BadRequest(String),
    Io(std::io::Error),
}

struct ParsedHead {
    method: String,
    uri: String,
    path: String,
    version: u8,
    headers: Vec<(String, String)>,
    content_length: Option<usize>,
    chunked: bool,
    expect_100: bool,
    keep_alive: bool,
}

fn read_http_head(reader: &mut impl BufRead, max_head: usize) -> Result<Option<Vec<u8>>, HttpReadError> {
    let mut buf = Vec::with_capacity(512);
    loop {
        let prev = buf.len();
        let n = reader.read_until(b'\n', &mut buf).map_err(HttpReadError::Io)?;
        if n == 0 {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Err(HttpReadError::BadRequest("unexpected EOF in headers".to_string()))
            };
        }
        if buf.len() > max_head {
            return Err(HttpReadError::HeadTooLarge);
        }
        let line = &buf[prev..];
        if line == b"\r\n" || line == b"\n" {
            return Ok(Some(buf));
        }
    }
}

#[derive(Default)]
struct HeaderMeta {
    content_length: Option<usize>,
    chunked: bool,
    expect_100: bool,
    conn_hdr: Option<String>,
}

fn apply_parsed_header(name: &str, val: &str, meta: &mut HeaderMeta) -> Result<(), HttpReadError> {
    if name.eq_ignore_ascii_case("Content-Length") {
        let len = val
            .parse::<usize>()
            .map_err(|_| HttpReadError::BadRequest("invalid Content-Length".to_string()))?;
        if len > MAX_POST_BODY_BYTES {
            return Err(HttpReadError::BodyTooLarge);
        }
        meta.content_length = Some(len);
    } else if name.eq_ignore_ascii_case("Transfer-Encoding") {
        if val.to_ascii_lowercase().contains("chunked") {
            meta.chunked = true;
        }
    } else if name.eq_ignore_ascii_case("Expect") {
        if val.eq_ignore_ascii_case("100-continue") {
            meta.expect_100 = true;
        }
    } else if name.eq_ignore_ascii_case("Connection") {
        meta.conn_hdr = Some(val.to_ascii_lowercase());
    }
    Ok(())
}

fn resolve_keep_alive(version: u8, conn_hdr: Option<&str>) -> bool {
    match conn_hdr {
        Some(v) if v.contains("close") => false,
        Some(v) if v.contains("keep-alive") => true,
        _ => version >= 1,
    }
}

fn parse_http_head(raw: &[u8]) -> Result<ParsedHead, HttpReadError> {
    let mut headers_buf = [httparse::EMPTY_HEADER; 64];
    let mut parsed = httparse::Request::new(&mut headers_buf);
    match parsed.parse(raw) {
        Ok(httparse::Status::Complete(_)) => {}
        Ok(httparse::Status::Partial) => {
            return Err(HttpReadError::BadRequest("incomplete HTTP request".to_string()));
        }
        Err(e) => {
            return Err(HttpReadError::BadRequest(format!("malformed HTTP request: {e}")));
        }
    }
    let method = parsed.method.unwrap_or("").to_string();
    let uri = parsed.path.unwrap_or("/").to_string();
    let path = uri.split('?').next().unwrap_or(&uri).to_string();
    let version = parsed.version.unwrap_or(1);

    let mut headers = Vec::with_capacity(parsed.headers.len());
    let mut meta = HeaderMeta::default();
    for h in parsed.headers.iter() {
        let val = std::str::from_utf8(h.value)
            .map_err(|_| HttpReadError::BadRequest("non-UTF8 header value".to_string()))?
            .trim()
            .to_string();
        apply_parsed_header(h.name, &val, &mut meta)?;
        headers.push((h.name.to_string(), val));
    }

    Ok(ParsedHead {
        method,
        uri,
        path,
        version,
        headers,
        content_length: meta.content_length,
        chunked: meta.chunked,
        expect_100: meta.expect_100,
        keep_alive: resolve_keep_alive(version, meta.conn_hdr.as_deref()),
    })
}

fn read_chunk_size(reader: &mut impl BufRead, line: &mut String) -> Result<usize, HttpReadError> {
    line.clear();
    let n = reader.read_line(line).map_err(HttpReadError::Io)?;
    if n == 0 {
        return Err(HttpReadError::BadRequest("unexpected EOF in chunked body".to_string()));
    }
    let hex_part = line.trim_end_matches(['\r', '\n']).split(';').next().unwrap_or("").trim();
    usize::from_str_radix(hex_part, 16)
        .map_err(|_| HttpReadError::BadRequest("invalid chunk size".to_string()))
}

fn read_chunked_body(reader: &mut impl BufRead, max_bytes: usize) -> Result<Vec<u8>, HttpReadError> {
    let mut body = Vec::new();
    let mut line = String::new();
    loop {
        let chunk_len = read_chunk_size(reader, &mut line)?;
        if chunk_len == 0 {
            drain_chunk_trailers(reader)?;
            return Ok(body);
        }
        let new_len = body
            .len()
            .checked_add(chunk_len)
            .filter(|&total| total <= max_bytes)
            .ok_or(HttpReadError::BodyTooLarge)?;
        let old_len = body.len();
        body.resize(new_len, 0);
        reader.read_exact(&mut body[old_len..]).map_err(HttpReadError::Io)?;
        line.clear();
        reader.read_line(&mut line).map_err(HttpReadError::Io)?;
    }
}

fn drain_chunk_trailers(reader: &mut impl BufRead) -> Result<(), HttpReadError> {
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).map_err(HttpReadError::Io)?;
        if n == 0 || line == "\r\n" || line == "\n" {
            return Ok(());
        }
    }
}

pub fn read_http_request(
    reader: &mut impl BufRead,
    on_expect_100: &mut dyn FnMut(),
) -> Result<Option<(HttpRequest, bool)>, HttpReadError> {
    let Some(raw_head) = read_http_head(reader, MAX_HEAD_BYTES)? else {
        return Ok(None);
    };
    let head = parse_http_head(&raw_head)?;
    if head.expect_100 {
        on_expect_100();
    }
    let body = if head.chunked {
        read_chunked_body(reader, MAX_POST_BODY_BYTES)?
    } else if let Some(len) = head.content_length {
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).map_err(HttpReadError::Io)?;
        buf
    } else {
        Vec::new()
    };

    Ok(Some((
        HttpRequest {
            method: head.method,
            uri: head.uri,
            path: head.path,
            version: head.version,
            headers: head.headers,
            body,
        },
        head.keep_alive,
    )))
}

pub fn write_http_response(
    writer: &mut impl Write,
    resp: &HttpResponse,
    keep_alive: bool,
) -> std::io::Result<()> {
    let mut head = String::with_capacity(256);
    let _ = write!(head, "HTTP/1.1 {} {}\r\n", resp.status, resp.reason);
    for (k, v) in &resp.headers {
        if !k.eq_ignore_ascii_case("Content-Length") && !k.eq_ignore_ascii_case("Connection") {
            let _ = write!(head, "{k}: {v}\r\n");
        }
    }
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let _ = write!(
        head,
        "Content-Length: {}\r\nConnection: {conn}\r\n\r\n",
        resp.body.len()
    );
    let mut out = head.into_bytes();
    out.extend_from_slice(&resp.body);
    writer.write_all(&out)?;
    writer.flush()
}

fn write_sse_chunk(writer: &mut impl Write, data: &[u8]) -> std::io::Result<()> {
    let mut prefix = String::with_capacity(16 + data.len() + 2);
    let _ = write!(prefix, "{:x}\r\n", data.len());
    let mut out = prefix.into_bytes();
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
    writer.write_all(&out)?;
    writer.flush()
}

fn write_sse_head(stream: &mut TcpStream, session_id: &str) -> std::io::Result<()> {
    let mut head = String::from(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: text/event-stream\r\n\
         Cache-Control: no-cache\r\n\
         Connection: keep-alive\r\n\
         Transfer-Encoding: chunked\r\n",
    );
    if !session_id.is_empty() {
        let _ = write!(head, "{MCP_SESSION_HEADER}: {session_id}\r\n");
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes())?;
    write_sse_chunk(stream, b": connected\n\n")
}

fn sse_handle_ready(stream: &mut TcpStream) -> bool {
    if is_tcp_peer_closed(stream.as_raw_fd()) {
        return false;
    }
    let mut discard = [0u8; 256];
    let _ = stream.read(&mut discard);
    true
}

fn sse_handle_timeout(writer: &mut impl Write, state: &AppState, session_id: &str) -> bool {
    let valid = session_id.is_empty() || state.sessions.touch(session_id);
    if !valid {
        return false;
    }
    state.tasks.touch_activity();
    write_sse_chunk(writer, b": keepalive\n\n").is_ok()
}

fn sse_poll_step(stream: &mut TcpStream, state: &AppState, session_id: &str) -> bool {
    match poll_fd_or_wake(stream.as_raw_fd(), state.shutdown.wake_fd(), 25_000) {
        PollOutcome::Ready => sse_handle_ready(stream),
        PollOutcome::Timeout => sse_handle_timeout(stream, state, session_id),
        PollOutcome::Woken | PollOutcome::PeerClosed | PollOutcome::Error(_) => false,
    }
}

fn serve_sse_stream(stream: &mut TcpStream, state: &AppState, session_id: &str) {
    if write_sse_head(stream, session_id).is_err() {
        return;
    }
    while sse_poll_step(stream, state, session_id) {}
}

fn send_read_error(writer: &mut impl Write, err: &HttpReadError) {
    let resp = match err {
        HttpReadError::HeadTooLarge | HttpReadError::BodyTooLarge => {
            HttpResponse::json(413, "Payload Too Large", &error_json("payload too large"))
        }
        HttpReadError::BadRequest(msg) => {
            HttpResponse::json(400, "Bad Request", &error_json(msg))
        }
        HttpReadError::Io(_) => return,
    };
    let _ = write_http_response(writer, &resp, false);
}

fn wait_for_request_bytes(reader: &BufReader<TcpStream>, state: &AppState) -> bool {
    if !reader.buffer().is_empty() {
        return true;
    }
    matches!(
        poll_fd_or_wake(reader.get_ref().as_raw_fd(), state.shutdown.wake_fd(), 60_000),
        PollOutcome::Ready
    )
}

enum ConnStep {
    Continue,
    UpgradeSse(String),
    Close,
}

fn dispatch_conn_request(
    reader: &mut BufReader<TcpStream>,
    state: &AppState,
    req: HttpRequest,
    keep_alive: bool,
) -> ConnStep {
    if req.method == "GET" && req.path == state.mcp_path {
        if handle_sse_connection(state, reader.get_mut(), &req, keep_alive) {
            state.tasks.touch_activity();
            return ConnStep::UpgradeSse(req.header(MCP_SESSION_HEADER).to_string());
        }
        return if keep_alive { ConnStep::Continue } else { ConnStep::Close };
    }
    let resp = handle_http_request(state, req);
    let keep = keep_alive && !state.shutdown.is_triggered();
    if write_http_response(reader.get_mut(), &resp, keep).is_ok() && keep {
        ConnStep::Continue
    } else {
        ConnStep::Close
    }
}

fn read_conn_request(reader: &mut BufReader<TcpStream>) -> Option<(HttpRequest, bool)> {
    let mut stream_100 = reader.get_ref().try_clone().ok();
    let mut on_100 = || {
        if let Some(ref mut s) = stream_100 {
            let _ = s.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
            let _ = s.flush();
        }
    };
    match read_http_request(reader, &mut on_100) {
        Ok(Some(pair)) => Some(pair),
        Ok(None) => None,
        Err(err) => {
            send_read_error(reader.get_mut(), &err);
            None
        }
    }
}

pub fn serve_connection(stream: TcpStream, state: Arc<AppState>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
    let mut reader = BufReader::new(stream);

    while wait_for_request_bytes(&reader, &state) {
        let Some((req, keep_alive)) = read_conn_request(&mut reader) else {
            break;
        };
        match dispatch_conn_request(&mut reader, &state, req, keep_alive) {
            ConnStep::Continue => {}
            ConnStep::Close => break,
            ConnStep::UpgradeSse(sid) => {
                let mut tcp = reader.into_inner();
                serve_sse_stream(&mut tcp, &state, &sid);
                break;
            }
        }
    }
}

fn handle_sse_connection(
    state: &AppState,
    writer: &mut impl Write,
    req: &HttpRequest,
    keep_alive: bool,
) -> bool {
    let start = Instant::now();
    if state.verbose {
        log_verbose_request(state, &req.method, &req.uri, &req.headers);
    }
    match validate_sse_request(state, req) {
        Ok(sid) => {
            if state.verbose {
                let mut mock = HttpResponse::empty(200, "OK")
                    .with_header("Content-Type", "text/event-stream");
                if !sid.is_empty() {
                    mock = mock.with_header(MCP_SESSION_HEADER, sid);
                }
                log_verbose_response(state, &req.method, &req.uri, &mock, start.elapsed());
            }
            true
        }
        Err(err_resp) => {
            if state.verbose {
                log_verbose_response(state, &req.method, &req.uri, &err_resp, start.elapsed());
            }
            let _ = write_http_response(writer, &err_resp, keep_alive);
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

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
        let empty = Vec::new();
        assert_eq!(format_safe_request_headers(&empty), "none");

        let headers = vec![
            ("Accept".to_string(), "application/json".to_string()),
            ("Authorization".to_string(), "Bearer secret".to_string()),
            (MCP_SESSION_HEADER.to_string(), "mcp-123".to_string()),
        ];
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
        let (msgs, is_batch) =
            parse_rpc_payload(br#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#).unwrap();
        assert!(is_batch);
        assert_eq!(msgs.len(), 1);
    }

    #[test]
    fn test_read_http_request_content_length_and_chunked() {
        let raw = b"POST /mcp?x=1 HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\nExpect: 100-continue\r\n\r\n{}";
        let mut cursor = Cursor::new(&raw[..]);
        let mut got_100 = false;
        let (req, keep_alive) = read_http_request(&mut cursor, &mut || got_100 = true)
            .unwrap()
            .unwrap();
        assert!(got_100);
        assert!(keep_alive);
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/mcp");
        assert_eq!(req.body, b"{}");
        assert!(read_http_request(&mut cursor, &mut || {}).unwrap().is_none());

        let chunked = b"POST /mcp HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5;ext=1\r\nhello\r\n1\r\n!\r\n0\r\nX-Trailer: 1\r\n\r\n";
        let mut c2 = Cursor::new(&chunked[..]);
        let (req2, keep2) = read_http_request(&mut c2, &mut || {}).unwrap().unwrap();
        assert!(!keep2);
        assert_eq!(req2.body, b"hello!");

        let too_big = format!("POST /mcp HTTP/1.1\r\nContent-Length: {}\r\n\r\n", MAX_POST_BODY_BYTES + 1);
        let mut c3 = Cursor::new(too_big.as_bytes());
        assert!(matches!(
            read_http_request(&mut c3, &mut || {}),
            Err(HttpReadError::BodyTooLarge)
        ));

        let bad = b"BAD REQUEST\r\n\r\n";
        let mut c4 = Cursor::new(&bad[..]);
        assert!(matches!(
            read_http_request(&mut c4, &mut || {}),
            Err(HttpReadError::BadRequest(_))
        ));
    }

    #[test]
    fn test_write_http_response() {
        let resp = HttpResponse::json(200, "OK", &JsonValue::object(vec![("ok", JsonValue::Bool(true))]))
            .with_header(MCP_SESSION_HEADER, "mcp-1");
        let mut out = Vec::new();
        write_http_response(&mut out, &resp, true).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(text.contains("Content-Type: application/json\r\n"));
        assert!(text.contains("Mcp-Session-Id: mcp-1\r\n"));
        assert!(text.contains("Connection: keep-alive\r\n"));
        assert!(text.ends_with("\r\n\r\n{\"ok\":true}"));
    }

    #[test]
    fn test_sse_handle_timeout() {
        use crate::config::ShellCommand;
        use crate::safety::CommandFilter;
        use crate::task::TaskConfig;

        let tasks = Arc::new(TaskManager::new(TaskConfig {
            shell: ShellCommand {
                bin: "/bin/sh".into(),
                flag: "-c".into(),
            },
            default_timeout_sec: 10,
            max_concurrent: 1,
            max_tasks: 10,
            task_ttl: Duration::from_secs(60),
            filter: CommandFilter::new(false, &[]).unwrap(),
            logger: Logger::disabled(),
            verbose: false,
        }));
        let sessions = Arc::new(SessionStore::new(DEFAULT_SESSION_TTL));
        let sid = sessions.create();
        let state = AppState {
            dispatcher: Arc::new(McpDispatcher::new(Arc::clone(&tasks), "mcprun".into())),
            tasks: Arc::clone(&tasks),
            sessions: Arc::clone(&sessions),
            mcp_path: "/mcp".into(),
            auth_token: None,
            shutdown: ShutdownSignal::new().unwrap(),
            logger: Logger::disabled(),
            verbose: false,
        };

        std::thread::sleep(Duration::from_millis(40));
        assert!(tasks.idle_duration() >= Duration::from_millis(30));

        let mut out = Vec::new();
        assert!(sse_handle_timeout(&mut out, &state, ""));
        assert!(String::from_utf8(out).unwrap().contains(": keepalive\n\n"));
        assert!(tasks.idle_duration() < Duration::from_millis(30));

        let mut out2 = Vec::new();
        assert!(sse_handle_timeout(&mut out2, &state, &sid));
        assert!(!sse_handle_timeout(&mut out2, &state, "missing-sid"));
    }
}
