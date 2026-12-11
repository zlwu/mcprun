use crate::config::{DEFAULT_WAIT_SEC, TailLines, WaitSec};
use crate::json::{
    JsonValue, obj_opt_i64, obj_opt_str, obj_opt_u64, obj_opt_usize, obj_req_str,
};
use crate::task::{
    DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT, RunCommandInput, TaskManager, TaskStatusFilter,
};
use std::sync::Arc;

#[derive(Debug)]
pub struct JsonRpcMessage {
    pub jsonrpc: Option<String>,
    pub id: Option<JsonValue>,
    pub method: Option<String>,
    pub params: Option<JsonValue>,
}

impl JsonRpcMessage {
    pub fn from_json(val: JsonValue) -> Result<Self, String> {
        let JsonValue::Object(pairs) = val else {
            return Err("expected JSON object".to_string());
        };
        let mut msg = Self {
            jsonrpc: None,
            id: None,
            method: None,
            params: None,
        };
        for (k, v) in pairs {
            match k.as_str() {
                "jsonrpc" => msg.jsonrpc = opt_string_field("jsonrpc", v)?,
                "id" => msg.id = Some(v),
                "method" => msg.method = opt_string_field("method", v)?,
                "params" => msg.params = (!v.is_null()).then_some(v),
                _ => {}
            }
        }
        Ok(msg)
    }
}

fn opt_string_field(name: &str, v: JsonValue) -> Result<Option<String>, String> {
    match v {
        JsonValue::Null => Ok(None),
        JsonValue::Str(s) => Ok(Some(s)),
        _ => Err(format!("field {name} must be a string")),
    }
}

pub fn is_notification(msg: &JsonRpcMessage) -> bool {
    matches!(msg.id, None | Some(JsonValue::Null))
}

pub fn validate_rpc_request(msg: &JsonRpcMessage) -> Result<(), (i64, String)> {
    if msg.jsonrpc.as_deref() != Some("2.0") {
        return Err((-32600, "invalid request: jsonrpc must be \"2.0\"".to_string()));
    }
    let has_method = msg
        .method
        .as_deref()
        .map(str::trim)
        .is_some_and(|m| !m.is_empty());
    if !has_method {
        return Err((-32600, "invalid request: method is required".to_string()));
    }
    Ok(())
}

pub fn rpc_error(id: Option<JsonValue>, code: i64, msg: impl Into<String>) -> JsonValue {
    JsonValue::object(vec![
        ("jsonrpc", JsonValue::Str("2.0".to_string())),
        ("id", id.unwrap_or(JsonValue::Null)),
        (
            "error",
            JsonValue::object(vec![
                ("code", JsonValue::Int(code)),
                ("message", JsonValue::Str(msg.into())),
            ]),
        ),
    ])
}

fn rpc_result(id: Option<JsonValue>, result: JsonValue) -> JsonValue {
    JsonValue::object(vec![
        ("jsonrpc", JsonValue::Str("2.0".to_string())),
        ("id", id.unwrap_or(JsonValue::Null)),
        ("result", result),
    ])
}

pub struct McpDispatcher {
    tasks: Arc<TaskManager>,
    server_name: String,
}

impl McpDispatcher {
    pub fn new(tasks: Arc<TaskManager>, server_name: String) -> Self {
        Self { tasks, server_name }
    }

    pub async fn handle_request(&self, msg: JsonRpcMessage) -> JsonValue {
        if let Err((code, err_msg)) = validate_rpc_request(&msg) {
            return rpc_error(msg.id, code, err_msg);
        }
        let method = msg.method.as_deref().unwrap_or("");
        match method {
            "initialize" => self.handle_initialize(msg.id, msg.params.as_ref()),
            "ping" => rpc_result(msg.id, JsonValue::object(vec![])),
            "tools/list" => rpc_result(
                msg.id,
                JsonValue::object(vec![(
                    "tools",
                    JsonValue::Raw(TOOL_DEFINITIONS_JSON.to_string()),
                )]),
            ),
            "tools/call" => self.handle_tools_call(msg.id, msg.params).await,
            other => rpc_error(msg.id, -32601, format!("method not found: {other}")),
        }
    }

    fn handle_initialize(&self, id: Option<JsonValue>, params: Option<&JsonValue>) -> JsonValue {
        let proto_ver = params
            .and_then(|p| p.get("protocolVersion"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("2024-11-05");

        rpc_result(
            id,
            JsonValue::object(vec![
                ("protocolVersion", JsonValue::Str(proto_ver.to_string())),
                (
                    "capabilities",
                    JsonValue::object(vec![("tools", JsonValue::object(vec![]))]),
                ),
                (
                    "serverInfo",
                    JsonValue::object(vec![
                        ("name", JsonValue::Str(self.server_name.clone())),
                        ("title", JsonValue::Str(self.server_name.clone())),
                        (
                            "version",
                            JsonValue::Str(env!("CARGO_PKG_VERSION").to_string()),
                        ),
                    ]),
                ),
                (
                    "instructions",
                    JsonValue::Str(build_instructions().to_string()),
                ),
            ]),
        )
    }

    async fn handle_tools_call(
        &self,
        id: Option<JsonValue>,
        params: Option<JsonValue>,
    ) -> JsonValue {
        let params_val = params.unwrap_or(JsonValue::Null);
        let name = match obj_req_str(&params_val, "name") {
            Ok(n) => n,
            Err(e) => return rpc_error(id, -32602, format!("invalid tools/call params: {e}")),
        };
        let arguments = params_val.get("arguments").cloned();
        let (text, is_err) = self.call_tool(&name, arguments).await;
        rpc_result(
            id,
            JsonValue::object(vec![
                (
                    "content",
                    JsonValue::Array(vec![JsonValue::object(vec![
                        ("type", JsonValue::Str("text".to_string())),
                        ("text", JsonValue::Str(text)),
                    ])]),
                ),
                ("isError", JsonValue::Bool(is_err)),
            ]),
        )
    }

    async fn call_tool(&self, name: &str, raw_args: Option<JsonValue>) -> (String, bool) {
        let args = raw_args.unwrap_or(JsonValue::Null);
        match name {
            "run_cmd" => self.call_run_cmd(args).await,
            "get_task_status" => self.call_get_task_status(args).await,
            "cancel_task" => self.call_cancel_task(args).await,
            "list_tasks" => self.call_list_tasks(args).await,
            other => (format!("unknown tool: {other}"), true),
        }
    }

    async fn call_run_cmd(&self, args: JsonValue) -> (String, bool) {
        let parsed = match parse_run_cmd_args(&args) {
            Ok(a) => a,
            Err(e) => return (format!("invalid arguments for run_cmd: {e}"), true),
        };
        match self.tasks.run_command(parsed).await {
            Ok(resp) => (resp.to_json().to_json_string(), false),
            Err(e) => (e, true),
        }
    }

    async fn call_get_task_status(&self, args: JsonValue) -> (String, bool) {
        let (task_id, wait_sec, tail_lines) = match parse_status_args(&args) {
            Ok(v) => v,
            Err(e) => return (format!("invalid arguments for get_task_status: {e}"), true),
        };
        let trimmed = task_id.trim();
        if trimmed.is_empty() {
            return ("task_id is required".to_string(), true);
        }
        match self
            .tasks
            .get_task_status(trimmed, wait_sec, tail_lines)
            .await
        {
            Ok(resp) => (resp.to_json().to_json_string(), false),
            Err(e) => (e, true),
        }
    }

    async fn call_cancel_task(&self, args: JsonValue) -> (String, bool) {
        let task_id = match obj_req_str(&args, "task_id") {
            Ok(s) => s,
            Err(e) => return (format!("invalid arguments for cancel_task: {e}"), true),
        };
        let trimmed = task_id.trim();
        if trimmed.is_empty() {
            return ("task_id is required".to_string(), true);
        }
        match self.tasks.cancel_task(trimmed).await {
            Ok(resp) => (resp.to_json().to_json_string(), false),
            Err(e) => (e, true),
        }
    }

    async fn call_list_tasks(&self, args: JsonValue) -> (String, bool) {
        let (status, limit_opt) = if args.is_null() {
            (None, None)
        } else {
            match parse_list_args(&args) {
                Ok(v) => v,
                Err(e) => return (format!("invalid arguments for list_tasks: {e}"), true),
            }
        };
        let filter = match TaskStatusFilter::parse(status.as_deref()) {
            Ok(f) => f,
            Err(e) => return (e, true),
        };
        let limit = limit_opt
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_LIST_LIMIT)
            .clamp(1, MAX_LIST_LIMIT);
        let resp = self.tasks.list_tasks(filter, limit).await;
        (resp.to_json().to_json_string(), false)
    }
}

fn parse_run_cmd_args(args: &JsonValue) -> Result<RunCommandInput, String> {
    Ok(RunCommandInput {
        command: obj_req_str(args, "command")?,
        cwd: obj_opt_str(args, "cwd")?,
        wait_sec: WaitSec::from_opt(obj_opt_i64(args, "wait_sec")?, DEFAULT_WAIT_SEC),
        timeout_sec: obj_opt_u64(args, "timeout_sec")?,
        tail_lines: TailLines::from_opt(obj_opt_usize(args, "tail_lines")?),
    })
}

fn parse_status_args(args: &JsonValue) -> Result<(String, WaitSec, TailLines), String> {
    Ok((
        obj_req_str(args, "task_id")?,
        WaitSec::from_opt(obj_opt_i64(args, "wait_sec")?, 0),
        TailLines::from_opt(obj_opt_usize(args, "tail_lines")?),
    ))
}

fn parse_list_args(args: &JsonValue) -> Result<(Option<String>, Option<usize>), String> {
    Ok((obj_opt_str(args, "status")?, obj_opt_usize(args, "limit")?))
}

fn build_instructions() -> &'static str {
    "Host shell execution server outside the client sandbox. Use `run_cmd` to run CLI/shell commands directly on the host machine (fast commands return within wait_sec; slower commands return a task_id for `get_task_status`, `cancel_task`, and `list_tasks`)."
}

pub const TOOL_DEFINITIONS_JSON: &str = concat!(
    r#"[{"name":"run_cmd","description":"Run an ordinary CLI/shell command directly on the host machine outside the client sandbox (e.g. git, gh, brew, npm/pip, curl, ssh, open, launchctl, build/test commands, or accessing unconnected directories and host credentials). Returns status, exit_code, and ANSI-cleaned output_tail directly if it completes within wait_sec (default 10s, max 15s); if still running, returns task_id so you can continue polling via get_task_status.","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{"command":{"type":"string","description":"Shell command line to execute on the host (executed via zsh -lc / sh -c)."},"cwd":{"type":"string","description":"Optional working directory path on the host machine."},"wait_sec":{"type":"integer","description":"Seconds to wait synchronously for completion before returning (default 10, max 15). Returns immediately once the command exits.","default":10,"minimum":0,"maximum":15},"timeout_sec":{"type":"integer","description":"Optional total execution timeout in seconds (defaults to server --timeout)."},"tail_lines":{"type":"integer","description":"Number of ANSI-cleaned trailing output lines to return (default 100).","default":100,"minimum":1}},"required":["command"]}},"#,
    r#"{"name":"get_task_status","description":"Check task status, exit code, and ANSI-cleaned output_tail. Supports long polling via wait_sec (up to 15s; recommended 10s to stay within MCP client timeouts).","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{"task_id":{"type":"string","description":"The task_id returned by run_cmd."},"wait_sec":{"type":"integer","description":"Long-poll wait time in seconds (default 0, max 15, recommended 10). Returns early as soon as the task finishes.","default":0,"minimum":0,"maximum":15},"tail_lines":{"type":"integer","description":"Number of ANSI-cleaned trailing output lines to return (default 100).","default":100,"minimum":1}},"required":["task_id"]}},"#,
    r#"{"name":"cancel_task","description":"Cancel a queued or running task (sends SIGTERM to process group, then SIGKILL after 5s).","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{"task_id":{"type":"string","description":"The task_id to cancel."}},"required":["task_id"]}},"#,
    r#"{"name":"list_tasks","description":"List recent or active tasks managed by mcprun, sorted newest first. Useful for tracking parallel commands or recovering task IDs.","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{"status":{"type":"string","description":"Optional status filter: all, active (queued+running), queued, running, done, failed, or cancelled.","enum":["all","active","queued","running","done","failed","cancelled"]},"limit":{"type":"integer","description":"Maximum number of tasks to return (default 20, max 100).","default":20,"minimum":1,"maximum":100}}}}]"#
);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ansi::Logger;
    use crate::config::ShellCommand;
    use crate::json::parse_json;
    use crate::safety::CommandFilter;
    use crate::task::TaskConfig;
    use std::time::Duration;

    fn dispatcher() -> McpDispatcher {
        let mgr = Arc::new(TaskManager::new(TaskConfig {
            shell: ShellCommand {
                bin: "/bin/sh".into(),
                flag: "-c".into(),
            },
            default_timeout_sec: 10,
            max_concurrent: 2,
            max_tasks: 10,
            task_ttl: Duration::from_secs(60),
            filter: CommandFilter::new(false, &[]).unwrap(),
            logger: Logger::disabled(),
            verbose: false,
        }));
        McpDispatcher::new(mgr, "mcprun".into())
    }

    #[test]
    fn test_tool_definitions_json_valid() {
        let parsed = parse_json(TOOL_DEFINITIONS_JSON.as_bytes()).unwrap();
        let arr = parsed.as_array().unwrap();
        assert_eq!(arr.len(), 4);
        assert_eq!(arr[0]["name"], "run_cmd");
        assert_eq!(arr[1]["name"], "get_task_status");
        assert_eq!(arr[2]["name"], "cancel_task");
        assert_eq!(arr[3]["name"], "list_tasks");
        for t in arr {
            assert_eq!(t["annotations"]["readOnlyHint"], true);
            assert_eq!(t["annotations"]["destructiveHint"], false);
        }
    }

    #[tokio::test]
    async fn test_validate_rpc_and_tool_error_paths() {
        let d = dispatcher();

        let empty = JsonRpcMessage::from_json(parse_json(b"{}").unwrap()).unwrap();
        let resp = d.handle_request(empty).await;
        assert_eq!(resp["error"]["code"], -32600);

        let no_method =
            JsonRpcMessage::from_json(parse_json(br#"{"jsonrpc":"2.0","id":1}"#).unwrap()).unwrap();
        let resp = d.handle_request(no_method).await;
        assert_eq!(resp["error"]["code"], -32600);

        for (tool, raw_args) in [
            ("unknown_tool", "{}"),
            ("run_cmd", r#"{"command":123}"#),
            ("run_cmd", r#"{"command":"  "}"#),
            ("get_task_status", "{}"),
            ("get_task_status", r#"{"task_id":"   "}"#),
            ("get_task_status", r#"{"task_id":"missing"}"#),
            ("cancel_task", "{}"),
            ("cancel_task", r#"{"task_id":"  "}"#),
            ("cancel_task", r#"{"task_id":"missing"}"#),
            ("list_tasks", r#"{"limit":"bad"}"#),
            ("list_tasks", r#"{"status":"bogus"}"#),
        ] {
            let args = parse_json(raw_args.as_bytes()).unwrap();
            let (text, is_err) = d.call_tool(tool, Some(args)).await;
            assert!(is_err, "expected error for {tool}: got {text}");
        }

        let (text, is_err) = d.call_tool("list_tasks", None).await;
        assert!(!is_err, "expected ok for empty list_tasks: {text}");
    }
}
