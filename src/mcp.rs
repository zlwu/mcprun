use crate::config::{
    DEFAULT_INSTRUCTIONS, DEFAULT_RUN_OUTPUT_MAX_BYTES, DEFAULT_RUN_TAIL_LINES, DEFAULT_WAIT_SEC,
    ShellCommand, TailLines, WaitSec,
};
use crate::json::{
    JsonValue, obj_opt_i64, obj_opt_str, obj_opt_u64, obj_opt_usize, obj_req_str,
    write_escaped_str,
};
use crate::task::{
    DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT, RunCommandInput, RunCommandResponse, TaskManager,
    TaskStatusFilter,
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
    instructions: String,
    tools_json: String,
}

impl McpDispatcher {
    pub fn new(tasks: Arc<TaskManager>, server_name: String) -> Self {
        Self::with_instructions(tasks, server_name, DEFAULT_INSTRUCTIONS.to_string())
    }

    pub fn with_instructions(
        tasks: Arc<TaskManager>,
        server_name: String,
        instructions: String,
    ) -> Self {
        let tools_json = build_tool_definitions_json(tasks.shell());
        Self {
            tasks,
            server_name,
            instructions,
            tools_json,
        }
    }

    pub fn handle_request(&self, msg: JsonRpcMessage) -> JsonValue {
        if let Err((code, err_msg)) = validate_rpc_request(&msg) {
            return rpc_error(msg.id, code, err_msg);
        }
        let method = msg.method.as_deref().unwrap_or("");
        match method {
            "initialize" => self.handle_initialize(msg.id, msg.params.as_ref()),
            "ping" => rpc_result(msg.id, JsonValue::object(vec![])),
            "tools/list" => rpc_result(
                msg.id,
                JsonValue::object(vec![("tools", JsonValue::Raw(self.tools_json.clone()))]),
            ),
            "tools/call" => self.handle_tools_call(msg.id, msg.params),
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
                    JsonValue::Str(self.instructions.clone()),
                ),
            ]),
        )
    }

    fn handle_tools_call(&self, id: Option<JsonValue>, params: Option<JsonValue>) -> JsonValue {
        let params_val = params.unwrap_or(JsonValue::Null);
        let name = match obj_req_str(&params_val, "name") {
            Ok(n) => n,
            Err(e) => return rpc_error(id, -32602, format!("invalid tools/call params: {e}")),
        };
        let arguments = params_val.get("arguments").cloned();
        let (text, is_err) = self.call_tool(&name, arguments);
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

    fn call_tool(&self, name: &str, raw_args: Option<JsonValue>) -> (String, bool) {
        let args = raw_args.unwrap_or(JsonValue::Null);
        match name {
            "run_command" => self.call_run_command(args),
            "get_task_status" => self.call_get_task_status(args),
            "cancel_task" => self.call_cancel_task(args),
            "list_tasks" => self.call_list_tasks(args),
            "run_cmd" | "shell_exec" => {
                (format!("unknown tool: {name} (use run_command instead)"), true)
            }
            other => (format!("unknown tool: {other}"), true),
        }
    }

    fn call_run_command(&self, args: JsonValue) -> (String, bool) {
        let parsed = match parse_run_command_args(&args) {
            Ok(a) => a,
            Err(e) => return (format!("invalid arguments for run_command: {e}"), true),
        };
        match self.tasks.run_command(parsed) {
            Ok(resp) => (
                RunCommandResponse::from_status(resp, DEFAULT_RUN_OUTPUT_MAX_BYTES)
                    .to_json()
                    .to_json_string(),
                false,
            ),
            Err(e) => (e, true),
        }
    }

    fn call_get_task_status(&self, args: JsonValue) -> (String, bool) {
        let (task_id, wait_sec, tail_lines) = match parse_status_args(&args) {
            Ok(v) => v,
            Err(e) => return (format!("invalid arguments for get_task_status: {e}"), true),
        };
        let trimmed = task_id.trim();
        if trimmed.is_empty() {
            return ("task_id is required".to_string(), true);
        }
        match self.tasks.get_task_status(trimmed, wait_sec, tail_lines) {
            Ok(resp) => (resp.to_json().to_json_string(), false),
            Err(e) => (e, true),
        }
    }

    fn call_cancel_task(&self, args: JsonValue) -> (String, bool) {
        let task_id = match obj_req_str(&args, "task_id") {
            Ok(s) => s,
            Err(e) => return (format!("invalid arguments for cancel_task: {e}"), true),
        };
        let trimmed = task_id.trim();
        if trimmed.is_empty() {
            return ("task_id is required".to_string(), true);
        }
        match self.tasks.cancel_task(trimmed) {
            Ok(resp) => (resp.to_json().to_json_string(), false),
            Err(e) => (e, true),
        }
    }

    fn call_list_tasks(&self, args: JsonValue) -> (String, bool) {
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
        let resp = self.tasks.list_tasks(filter, limit);
        (resp.to_json().to_json_string(), false)
    }
}

fn parse_run_command_args(args: &JsonValue) -> Result<RunCommandInput, String> {
    Ok(RunCommandInput {
        command: obj_req_str(args, "command")?,
        cwd: obj_opt_str(args, "cwd")?,
        wait_sec: WaitSec::from_opt(obj_opt_i64(args, "wait_sec")?, DEFAULT_WAIT_SEC),
        timeout_sec: obj_opt_u64(args, "timeout_sec")?,
        tail_lines: TailLines::from_opt_or(
            obj_opt_usize(args, "tail_lines")?,
            DEFAULT_RUN_TAIL_LINES,
        ),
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

fn run_command_description(shell: &ShellCommand) -> String {
    if shell.is_bash() {
        format!(
            "Run a host bash {} (3.2+) command/script outside the sandbox (git, gh, brew, npm/pip, curl, ssh, build/test). Returns task_id if still running.",
            shell.flag
        )
    } else {
        format!(
            "Run a host {} {} command outside the sandbox (git, gh, brew, npm/pip, curl, ssh, build/test). Returns task_id if still running.",
            shell.bin, shell.flag
        )
    }
}

const TOOL_DEFINITIONS_PREFIX: &str = r#"[{"name":"run_command","description":"#;

const TOOL_DEFINITIONS_SUFFIX: &str = concat!(
    r#","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{"command":{"type":"string","description":"Command or script."},"cwd":{"type":"string","description":"Optional working directory."},"wait_sec":{"type":"integer","description":"Sync wait seconds before returning (default 15, max 25).","default":15,"minimum":0,"maximum":25},"timeout_sec":{"type":"integer","description":"Optional execution timeout in seconds (defaults to --timeout)."},"tail_lines":{"type":"integer","description":"Trailing ANSI-cleaned lines (default 60; output_tail capped at 12KB).","default":60,"minimum":1}},"required":["command"]}},"#,
    r#"{"name":"get_task_status","description":"Check task status, exit_code, and output_tail. Supports long polling via wait_sec (max 25s).","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{"task_id":{"type":"string","description":"Task ID returned by run_command."},"wait_sec":{"type":"integer","description":"Long-poll seconds (default 0, max 25). Returns early when done.","default":0,"minimum":0,"maximum":25},"tail_lines":{"type":"integer","description":"Trailing ANSI-cleaned lines (default 100).","default":100,"minimum":1}},"required":["task_id"]}},"#,
    r#"{"name":"cancel_task","description":"Cancel a queued or running task (SIGTERM then SIGKILL after 5s).","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{"task_id":{"type":"string","description":"Task ID to cancel."}},"required":["task_id"]}},"#,
    r#"{"name":"list_tasks","description":"List recent or active tasks (newest first).","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{"status":{"type":"string","description":"Status filter: all, active, queued, running, done, failed, or cancelled.","enum":["all","active","queued","running","done","failed","cancelled"]},"limit":{"type":"integer","description":"Max tasks to return (default 20, max 100).","default":20,"minimum":1,"maximum":100}}}}]"#
);

pub fn build_tool_definitions_json(shell: &ShellCommand) -> String {
    let desc = run_command_description(shell);
    let mut out =
        String::with_capacity(TOOL_DEFINITIONS_PREFIX.len() + TOOL_DEFINITIONS_SUFFIX.len() + desc.len() + 16);
    out.push_str(TOOL_DEFINITIONS_PREFIX);
    write_escaped_str(&mut out, &desc);
    out.push_str(TOOL_DEFINITIONS_SUFFIX);
    out
}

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
        let bash_shell = ShellCommand {
            bin: "/bin/bash".into(),
            flag: "-lc".into(),
        };
        let parsed = parse_json(build_tool_definitions_json(&bash_shell).as_bytes()).unwrap();
        let arr = parsed.as_array().unwrap();
        assert_eq!(arr.len(), 4);
        assert_eq!(arr[0]["name"], "run_command");
        assert_eq!(arr[1]["name"], "get_task_status");
        assert_eq!(arr[2]["name"], "cancel_task");
        assert_eq!(arr[3]["name"], "list_tasks");
        assert_eq!(arr[0]["inputSchema"]["properties"]["wait_sec"]["default"], 15);
        assert_eq!(arr[0]["inputSchema"]["properties"]["wait_sec"]["maximum"], 25);
        assert_eq!(arr[0]["inputSchema"]["properties"]["tail_lines"]["default"], 60);
        assert_eq!(arr[1]["inputSchema"]["properties"]["wait_sec"]["default"], 0);
        assert_eq!(arr[1]["inputSchema"]["properties"]["wait_sec"]["maximum"], 25);
        for t in arr {
            assert_eq!(t["annotations"]["readOnlyHint"], true);
            assert_eq!(t["annotations"]["destructiveHint"], false);
        }
        let bash_tool_desc = arr[0]["description"].as_str().unwrap();
        assert!(bash_tool_desc.contains("bash -lc (3.2+)"));
        assert_eq!(
            arr[0]["inputSchema"]["properties"]["command"]["description"],
            "Command or script."
        );

        let sh_shell = ShellCommand {
            bin: "/bin/sh".into(),
            flag: "-c".into(),
        };
        let sh_parsed = parse_json(build_tool_definitions_json(&sh_shell).as_bytes()).unwrap();
        let sh_tool_desc = sh_parsed.as_array().unwrap()[0]["description"]
            .as_str()
            .unwrap();
        assert!(sh_tool_desc.contains("/bin/sh -c"));
        assert!(!sh_tool_desc.contains("bash"));

        let weird_shell = ShellCommand {
            bin: r#"/opt/my "custom"\shell"#.into(),
            flag: "-c".into(),
        };
        let weird_parsed =
            parse_json(build_tool_definitions_json(&weird_shell).as_bytes()).unwrap();
        let weird_tool_desc = weird_parsed.as_array().unwrap()[0]["description"]
            .as_str()
            .unwrap();
        assert!(weird_tool_desc.contains(r#"/opt/my "custom"\shell -c"#));
    }

    #[test]
    fn test_validate_rpc_and_tool_error_paths() {
        let d = dispatcher();

        let empty = JsonRpcMessage::from_json(parse_json(b"{}").unwrap()).unwrap();
        let resp = d.handle_request(empty);
        assert_eq!(resp["error"]["code"], -32600);

        let no_method =
            JsonRpcMessage::from_json(parse_json(br#"{"jsonrpc":"2.0","id":1}"#).unwrap()).unwrap();
        let resp = d.handle_request(no_method);
        assert_eq!(resp["error"]["code"], -32600);

        for (tool, raw_args) in [
            ("unknown_tool", "{}"),
            ("run_command", r#"{"command":123}"#),
            ("run_command", r#"{"command":"  "}"#),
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
            let (text, is_err) = d.call_tool(tool, Some(args));
            assert!(is_err, "expected error for {tool}: got {text}");
        }

        let (text, is_err) = d.call_tool("list_tasks", None);
        assert!(!is_err, "expected ok for empty list_tasks: {text}");

        for legacy in ["run_cmd", "shell_exec"] {
            let (text, is_err) = d.call_tool(legacy, None);
            assert!(is_err, "expected error for {legacy}");
            assert!(
                text.contains("use run_command instead"),
                "expected migration hint for {legacy}, got {text}"
            );
        }
    }

    #[test]
    fn test_initialize_instructions_default_and_custom() {
        let init_req = |id: i64| {
            JsonRpcMessage::from_json(
                parse_json(
                    format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"initialize","params":{{"protocolVersion":"2025-03-26"}}}}"#)
                        .as_bytes(),
                )
                .unwrap(),
            )
            .unwrap()
        };

        let d_default = dispatcher();
        let resp_default = d_default.handle_request(init_req(1));
        assert_eq!(resp_default["result"]["instructions"], DEFAULT_INSTRUCTIONS);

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
        let custom = "Custom instructions.\nTools: rg, jq, uv.";
        let d_custom = McpDispatcher::with_instructions(mgr, "mcprun".into(), custom.to_string());
        let resp_custom = d_custom.handle_request(init_req(2));
        assert_eq!(resp_custom["result"]["instructions"], custom);
    }
}
