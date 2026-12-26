use crate::config::{
    DEFAULT_INSTRUCTIONS, DEFAULT_RUN_OUTPUT_MAX_BYTES, DEFAULT_RUN_TAIL_LINES, DEFAULT_WAIT_SEC,
    ShellCommand, TailLines, WaitSec, merge_tool_description_appends,
};
use crate::json::{
    JsonValue, obj_opt_i64, obj_opt_str, obj_opt_u64, obj_opt_usize, obj_req_str,
    write_escaped_str,
};
use crate::task::{
    DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT, RunCommandInput, RunCommandResponse, TaskManager,
    TaskStatusFilter,
};
use std::collections::BTreeMap;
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
    tool_description_appends: BTreeMap<String, String>,
    tools_json: String,
}

impl McpDispatcher {
    pub fn new(tasks: Arc<TaskManager>, server_name: String) -> Self {
        Self::with_options(
            tasks,
            server_name,
            DEFAULT_INSTRUCTIONS.to_string(),
            &BTreeMap::new(),
        )
    }

    pub fn with_instructions(
        tasks: Arc<TaskManager>,
        server_name: String,
        instructions: String,
    ) -> Self {
        Self::with_options(tasks, server_name, instructions, &BTreeMap::new())
    }

    pub fn with_options(
        tasks: Arc<TaskManager>,
        server_name: String,
        instructions: String,
        tool_description_appends: &BTreeMap<String, String>,
    ) -> Self {
        let tools_json = build_tool_definitions_json(tasks.shell(), tool_description_appends);
        Self {
            tasks,
            server_name,
            instructions,
            tool_description_appends: tool_description_appends.clone(),
            tools_json,
        }
    }

    pub fn handle_request(&self, msg: JsonRpcMessage) -> JsonValue {
        self.handle_request_with_tool_appends(msg, None)
    }

    /// Like `handle_request`, with per-request tool description appends layered after the server-level ones.
    pub fn handle_request_with_tool_appends(
        &self,
        msg: JsonRpcMessage,
        extra_tool_descriptions: Option<&BTreeMap<String, String>>,
    ) -> JsonValue {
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
                    JsonValue::Raw(self.tools_json_for(extra_tool_descriptions)),
                )]),
            ),
            "tools/call" => self.handle_tools_call(msg.id, msg.params),
            other => rpc_error(msg.id, -32601, format!("method not found: {other}")),
        }
    }

    fn tools_json_for(&self, extra: Option<&BTreeMap<String, String>>) -> String {
        match extra.filter(|m| !m.is_empty()) {
            None => self.tools_json.clone(),
            Some(extra) => {
                let merged = merge_tool_description_appends(&self.tool_description_appends, extra);
                build_tool_definitions_json(self.tasks.shell(), &merged)
            }
        }
    }

    /// Returns every tool's final resolved description (server-level appends plus per-request `extra`).
    pub fn tool_descriptions_for(
        &self,
        extra: Option<&BTreeMap<String, String>>,
    ) -> Vec<(&'static str, String)> {
        match extra.filter(|m| !m.is_empty()) {
            None => build_tool_descriptions(self.tasks.shell(), &self.tool_description_appends),
            Some(extra) => {
                let merged = merge_tool_description_appends(&self.tool_description_appends, extra);
                build_tool_descriptions(self.tasks.shell(), &merged)
            }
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

const TOOL_ANNOTATIONS: &str = r#"{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}"#;

const GET_TASK_STATUS_DESC: &str =
    "Check task status, exit_code, and output_tail. Supports long polling via wait_sec (max 25s).";
const CANCEL_TASK_DESC: &str =
    "Cancel a queued or running task (SIGTERM then SIGKILL after 5s).";
const LIST_TASKS_DESC: &str = "List recent or active tasks (newest first).";

const RUN_COMMAND_SCHEMA: &str = r#"{"type":"object","properties":{"command":{"type":"string","description":"Command or script."},"cwd":{"type":"string","description":"Optional working directory."},"wait_sec":{"type":"integer","description":"Sync wait seconds before returning (default 15, max 25).","default":15,"minimum":0,"maximum":25},"timeout_sec":{"type":"integer","description":"Optional execution timeout in seconds (defaults to --timeout)."},"tail_lines":{"type":"integer","description":"Trailing ANSI-cleaned lines (default 60; output_tail capped at 12KB).","default":60,"minimum":1}},"required":["command"]}"#;
const GET_TASK_STATUS_SCHEMA: &str = r#"{"type":"object","properties":{"task_id":{"type":"string","description":"Task ID returned by run_command."},"wait_sec":{"type":"integer","description":"Long-poll seconds (default 0, max 25). Returns early when done.","default":0,"minimum":0,"maximum":25},"tail_lines":{"type":"integer","description":"Trailing ANSI-cleaned lines (default 100).","default":100,"minimum":1}},"required":["task_id"]}"#;
const CANCEL_TASK_SCHEMA: &str = r#"{"type":"object","properties":{"task_id":{"type":"string","description":"Task ID to cancel."}},"required":["task_id"]}"#;
const LIST_TASKS_SCHEMA: &str = r#"{"type":"object","properties":{"status":{"type":"string","description":"Status filter: all, active, queued, running, done, failed, or cancelled.","enum":["all","active","queued","running","done","failed","cancelled"]},"limit":{"type":"integer","description":"Max tasks to return (default 20, max 100).","default":20,"minimum":1,"maximum":100}}}"#;

const TOOL_SCHEMAS: [&str; 4] = [
    RUN_COMMAND_SCHEMA,
    GET_TASK_STATUS_SCHEMA,
    CANCEL_TASK_SCHEMA,
    LIST_TASKS_SCHEMA,
];

fn resolve_tool_description(
    name: &str,
    base_desc: &str,
    extra_descriptions: &BTreeMap<String, String>,
) -> String {
    if let Some(extra) = extra_descriptions
        .get(name)
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        format!("{base_desc}\n{extra}")
    } else {
        base_desc.to_string()
    }
}

/// Returns `(tool_name, final_description)` pairs for all exposed MCP tools in declaration order.
pub fn build_tool_descriptions(
    shell: &ShellCommand,
    extra_descriptions: &BTreeMap<String, String>,
) -> Vec<(&'static str, String)> {
    let run_desc = run_command_description(shell);
    let base = [
        ("run_command", run_desc.as_str()),
        ("get_task_status", GET_TASK_STATUS_DESC),
        ("cancel_task", CANCEL_TASK_DESC),
        ("list_tasks", LIST_TASKS_DESC),
    ];
    base.into_iter()
        .map(|(name, desc)| (name, resolve_tool_description(name, desc, extra_descriptions)))
        .collect()
}

fn append_tool_def(out: &mut String, first: bool, name: &str, desc: &str, schema_json: &str) {
    out.push_str(if first { "{\"name\":" } else { ",{\"name\":" });
    write_escaped_str(out, name);
    out.push_str(",\"description\":");
    write_escaped_str(out, desc);
    out.push_str(",\"annotations\":");
    out.push_str(TOOL_ANNOTATIONS);
    out.push_str(",\"inputSchema\":");
    out.push_str(schema_json);
    out.push('}');
}

pub fn build_tool_definitions_json(
    shell: &ShellCommand,
    extra_descriptions: &BTreeMap<String, String>,
) -> String {
    let mut out = String::new();
    out.push('[');
    for (idx, ((name, desc), schema)) in build_tool_descriptions(shell, extra_descriptions)
        .into_iter()
        .zip(TOOL_SCHEMAS)
        .enumerate()
    {
        append_tool_def(&mut out, idx == 0, name, &desc, schema);
    }
    out.push(']');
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
        let empty = BTreeMap::new();
        let parsed = parse_json(build_tool_definitions_json(&bash_shell, &empty).as_bytes()).unwrap();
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
        let sh_parsed = parse_json(build_tool_definitions_json(&sh_shell, &empty).as_bytes()).unwrap();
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
            parse_json(build_tool_definitions_json(&weird_shell, &empty).as_bytes()).unwrap();
        let weird_tool_desc = weird_parsed.as_array().unwrap()[0]["description"]
            .as_str()
            .unwrap();
        assert!(weird_tool_desc.contains(r#"/opt/my "custom"\shell -c"#));

        let blank_map = BTreeMap::from([("run_command".to_string(), "   ".to_string())]);
        let blank_extra =
            parse_json(build_tool_definitions_json(&bash_shell, &blank_map).as_bytes()).unwrap();
        assert_eq!(
            blank_extra.as_array().unwrap()[0]["description"]
                .as_str()
                .unwrap(),
            bash_tool_desc
        );

        let extra_run = "Extra tools: \"rg\", jq.\nSet FOO=1 BAR=2.";
        let extra_status = "Poll every 5s.";
        let extra_map = BTreeMap::from([
            ("run_command".to_string(), extra_run.to_string()),
            ("get_task_status".to_string(), extra_status.to_string()),
        ]);
        let extra_parsed =
            parse_json(build_tool_definitions_json(&bash_shell, &extra_map).as_bytes()).unwrap();
        let extra_arr = extra_parsed.as_array().unwrap();
        assert_eq!(
            extra_arr[0]["description"].as_str().unwrap(),
            format!("{bash_tool_desc}\n{extra_run}")
        );
        assert_eq!(
            extra_arr[1]["description"].as_str().unwrap(),
            format!("{GET_TASK_STATUS_DESC}\n{extra_status}")
        );
        for i in 2..4 {
            assert_eq!(extra_arr[i]["description"], arr[i]["description"]);
        }

        let mgr = Arc::new(TaskManager::new(TaskConfig {
            shell: bash_shell,
            default_timeout_sec: 10,
            max_concurrent: 2,
            max_tasks: 10,
            task_ttl: Duration::from_secs(60),
            filter: CommandFilter::new(false, &[]).unwrap(),
            logger: Logger::disabled(),
            verbose: false,
        }));
        let d_opts = McpDispatcher::with_options(
            mgr,
            "mcprun".into(),
            DEFAULT_INSTRUCTIONS.into(),
            &extra_map,
        );
        let list_req = JsonRpcMessage::from_json(
            parse_json(br#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#).unwrap(),
        )
        .unwrap();
        let list_resp = parse_json(d_opts.handle_request(list_req).to_json_string().as_bytes()).unwrap();
        let tools = list_resp["result"]["tools"].as_array().unwrap();
        assert_eq!(
            tools[0]["description"].as_str().unwrap(),
            format!("{bash_tool_desc}\n{extra_run}")
        );
        assert_eq!(
            tools[1]["description"].as_str().unwrap(),
            format!("{GET_TASK_STATUS_DESC}\n{extra_status}")
        );
        for i in 2..4 {
            assert_eq!(tools[i]["description"], arr[i]["description"]);
        }
    }

    #[test]
    fn test_handle_request_with_tool_appends() {
        let shell = ShellCommand {
            bin: "/bin/sh".into(),
            flag: "-c".into(),
        };
        let mgr = Arc::new(TaskManager::new(TaskConfig {
            shell,
            default_timeout_sec: 10,
            max_concurrent: 2,
            max_tasks: 10,
            task_ttl: Duration::from_secs(60),
            filter: CommandFilter::new(false, &[]).unwrap(),
            logger: Logger::disabled(),
            verbose: false,
        }));
        let cli = BTreeMap::from([
            ("run_command".to_string(), "cli".to_string()),
            ("get_task_status".to_string(), "cli-only".to_string()),
        ]);
        let d = McpDispatcher::with_options(mgr, "mcprun".into(), DEFAULT_INSTRUCTIONS.into(), &cli);
        let descs = |extra: Option<&BTreeMap<String, String>>| -> Vec<String> {
            let req = JsonRpcMessage::from_json(
                parse_json(br#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#).unwrap(),
            )
            .unwrap();
            let resp = d.handle_request_with_tool_appends(req, extra);
            let parsed = parse_json(resp.to_json_string().as_bytes()).unwrap();
            parsed["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["description"].as_str().unwrap().to_string())
                .collect()
        };
        let base = descs(None);
        assert!(base[0].ends_with("\ncli"));
        assert_eq!(descs(Some(&BTreeMap::new())), base);

        let extra = BTreeMap::from([
            ("run_command".to_string(), "query".to_string()),
            ("list_tasks".to_string(), "q-only".to_string()),
        ]);
        let with = descs(Some(&extra));
        assert_eq!(with[0], format!("{}\nquery", base[0]));
        assert_eq!(with[1], base[1]);
        assert_eq!(with[2], base[2]);
        assert_eq!(with[3], format!("{}\nq-only", base[3]));
        assert_eq!(descs(None), base);
    }

    #[test]
    fn test_build_tool_descriptions_and_dispatcher_view() {
        let bash = ShellCommand {
            bin: "/bin/bash".into(),
            flag: "-lc".into(),
        };
        let sh = ShellCommand {
            bin: "/bin/sh".into(),
            flag: "-c".into(),
        };
        let names = |d: &[(&str, String)]| d.iter().map(|(n, _)| n.to_string()).collect::<Vec<_>>();
        let empty = BTreeMap::new();
        let base = build_tool_descriptions(&bash, &empty);
        assert_eq!(
            names(&base),
            ["run_command", "get_task_status", "cancel_task", "list_tasks"]
        );
        assert!(base[0].1.contains("bash -lc (3.2+)"));
        assert!(build_tool_descriptions(&sh, &empty)[0].1.contains("/bin/sh -c"));
        assert_eq!(base[1].1, GET_TASK_STATUS_DESC);

        let extra = BTreeMap::from([
            ("run_command".to_string(), " hint ".to_string()),
            ("list_tasks".to_string(), "   ".to_string()),
        ]);
        let with = build_tool_descriptions(&bash, &extra);
        assert_eq!(with[0].1, format!("{}\nhint", base[0].1));
        assert_eq!(with[3].1, base[3].1);

        let mgr = Arc::new(TaskManager::new(TaskConfig {
            shell: sh,
            default_timeout_sec: 10,
            max_concurrent: 2,
            max_tasks: 10,
            task_ttl: Duration::from_secs(60),
            filter: CommandFilter::new(false, &[]).unwrap(),
            logger: Logger::disabled(),
            verbose: false,
        }));
        let cli = BTreeMap::from([("cancel_task".to_string(), "cli".to_string())]);
        let d = McpDispatcher::with_options(mgr, "mcprun".into(), DEFAULT_INSTRUCTIONS.into(), &cli);
        let plain = d.tool_descriptions_for(None);
        assert_eq!(plain[2].1, format!("{CANCEL_TASK_DESC}\ncli"));
        assert_eq!(d.tool_descriptions_for(Some(&BTreeMap::new())), plain);
        let query = BTreeMap::from([
            ("cancel_task".to_string(), "query".to_string()),
            ("run_command".to_string(), "q2".to_string()),
        ]);
        let layered = d.tool_descriptions_for(Some(&query));
        assert_eq!(layered[2].1, format!("{CANCEL_TASK_DESC}\ncli\nquery"));
        assert_eq!(layered[0].1, format!("{}\nq2", plain[0].1));
        assert_eq!(layered[1].1, plain[1].1);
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
