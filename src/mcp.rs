use crate::config::{DEFAULT_WAIT_SEC, TailLines, WaitSec};
use crate::task::{
    DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT, RunCommandInput, TaskManager, TaskStatusFilter,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Debug, Deserialize)]
pub struct JsonRpcMessage {
    #[serde(default)]
    pub jsonrpc: Option<String>,
    #[serde(default)]
    pub id: Option<Value>,
    #[serde(default)]
    pub method: Option<String>,
    #[serde(default)]
    pub params: Option<Value>,
}

pub fn is_notification(msg: &JsonRpcMessage) -> bool {
    matches!(msg.id, None | Some(Value::Null))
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

pub fn rpc_error(id: Option<Value>, code: i64, msg: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id.unwrap_or(Value::Null),
        "error": {
            "code": code,
            "message": msg.into(),
        }
    })
}

pub struct McpDispatcher {
    tasks: Arc<TaskManager>,
    server_name: String,
}

impl McpDispatcher {
    pub fn new(tasks: Arc<TaskManager>, server_name: String) -> Self {
        Self { tasks, server_name }
    }

    pub async fn handle_request(&self, msg: JsonRpcMessage) -> Value {
        if let Err((code, err_msg)) = validate_rpc_request(&msg) {
            return rpc_error(msg.id, code, err_msg);
        }
        let method = msg.method.as_deref().unwrap_or("");
        match method {
            "initialize" => self.handle_initialize(msg.id, msg.params.as_ref()),
            "ping" => json!({
                "jsonrpc": "2.0",
                "id": msg.id.unwrap_or(Value::Null),
                "result": {}
            }),
            "tools/list" => json!({
                "jsonrpc": "2.0",
                "id": msg.id.unwrap_or(Value::Null),
                "result": {
                    "tools": tool_definitions()
                }
            }),
            "tools/call" => self.handle_tools_call(msg.id, msg.params).await,
            other => rpc_error(msg.id, -32601, format!("method not found: {other}")),
        }
    }

    fn handle_initialize(&self, id: Option<Value>, params: Option<&Value>) -> Value {
        let proto_ver = params
            .and_then(|p| p.get("protocolVersion"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("2024-11-05");

        json!({
            "jsonrpc": "2.0",
            "id": id.unwrap_or(Value::Null),
            "result": {
                "protocolVersion": proto_ver,
                "capabilities": { "tools": {} },
                "serverInfo": {
                    "name": self.server_name,
                    "title": self.server_name,
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "instructions": build_instructions()
            }
        })
    }

    async fn handle_tools_call(&self, id: Option<Value>, params: Option<Value>) -> Value {
        #[derive(Deserialize)]
        struct CallParams {
            name: String,
            #[serde(default)]
            arguments: Option<Value>,
        }
        let params: CallParams = match serde_json::from_value(params.unwrap_or(Value::Null)) {
            Ok(p) => p,
            Err(e) => return rpc_error(id, -32602, format!("invalid tools/call params: {e}")),
        };
        let (text, is_err) = self.call_tool(&params.name, params.arguments).await;
        json!({
            "jsonrpc": "2.0",
            "id": id.unwrap_or(Value::Null),
            "result": {
                "content": [{ "type": "text", "text": text }],
                "isError": is_err
            }
        })
    }

    async fn call_tool(&self, name: &str, raw_args: Option<Value>) -> (String, bool) {
        let args = raw_args.unwrap_or(Value::Null);
        match name {
            "run_command" => self.call_run_command(args).await,
            "get_task_status" => self.call_get_task_status(args).await,
            "cancel_task" => self.call_cancel_task(args).await,
            "list_tasks" => self.call_list_tasks(args).await,
            other => (format!("unknown tool: {other}"), true),
        }
    }

    async fn call_run_command(&self, args: Value) -> (String, bool) {
        #[derive(Deserialize)]
        struct Args {
            command: String,
            #[serde(default)]
            cwd: Option<String>,
            #[serde(default)]
            wait_sec: Option<i64>,
            #[serde(default)]
            timeout_sec: Option<u64>,
            #[serde(default)]
            tail_lines: Option<usize>,
        }
        let parsed: Args = match serde_json::from_value(args) {
            Ok(a) => a,
            Err(e) => return (format!("invalid arguments for run_command: {e}"), true),
        };
        let input = RunCommandInput {
            command: parsed.command,
            cwd: parsed.cwd,
            wait_sec: WaitSec::from_opt(parsed.wait_sec, DEFAULT_WAIT_SEC),
            timeout_sec: parsed.timeout_sec,
            tail_lines: TailLines::from_opt(parsed.tail_lines),
        };
        match self.tasks.run_command(input).await {
            Ok(resp) => to_json_text(&resp),
            Err(e) => (e, true),
        }
    }

    async fn call_get_task_status(&self, args: Value) -> (String, bool) {
        #[derive(Deserialize)]
        struct Args {
            task_id: String,
            #[serde(default)]
            wait_sec: Option<i64>,
            #[serde(default)]
            tail_lines: Option<usize>,
        }
        let parsed: Args = match serde_json::from_value(args) {
            Ok(a) => a,
            Err(e) => return (format!("invalid arguments for get_task_status: {e}"), true),
        };
        let task_id = parsed.task_id.trim();
        if task_id.is_empty() {
            return ("task_id is required".to_string(), true);
        }
        let wait_sec = WaitSec::from_opt(parsed.wait_sec, 0);
        let tail_lines = TailLines::from_opt(parsed.tail_lines);
        match self
            .tasks
            .get_task_status(task_id, wait_sec, tail_lines)
            .await
        {
            Ok(resp) => to_json_text(&resp),
            Err(e) => (e, true),
        }
    }

    async fn call_cancel_task(&self, args: Value) -> (String, bool) {
        #[derive(Deserialize)]
        struct Args {
            task_id: String,
        }
        let parsed: Args = match serde_json::from_value(args) {
            Ok(a) => a,
            Err(e) => return (format!("invalid arguments for cancel_task: {e}"), true),
        };
        let task_id = parsed.task_id.trim();
        if task_id.is_empty() {
            return ("task_id is required".to_string(), true);
        }
        match self.tasks.cancel_task(task_id).await {
            Ok(resp) => to_json_text(&resp),
            Err(e) => (e, true),
        }
    }

    async fn call_list_tasks(&self, args: Value) -> (String, bool) {
        #[derive(Deserialize, Default)]
        struct Args {
            #[serde(default)]
            status: Option<String>,
            #[serde(default)]
            limit: Option<usize>,
        }
        let parsed: Args = if args.is_null() {
            Args::default()
        } else {
            match serde_json::from_value(args) {
                Ok(a) => a,
                Err(e) => return (format!("invalid arguments for list_tasks: {e}"), true),
            }
        };
        let filter = match TaskStatusFilter::parse(parsed.status.as_deref()) {
            Ok(f) => f,
            Err(e) => return (e, true),
        };
        let limit = parsed
            .limit
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_LIST_LIMIT)
            .clamp(1, MAX_LIST_LIMIT);
        let resp = self.tasks.list_tasks(filter, limit).await;
        to_json_text(&resp)
    }
}

fn to_json_text<T: serde::Serialize>(val: &T) -> (String, bool) {
    match serde_json::to_string(val) {
        Ok(s) => (s, false),
        Err(e) => (format!("serialize error: {e}"), true),
    }
}

fn build_instructions() -> &'static str {
    "Host shell execution server outside the client sandbox. Use `run_command` to run CLI/shell commands directly on the host machine (fast commands return within wait_sec; slower commands return a task_id for `get_task_status`, `cancel_task`, and `list_tasks`)."
}

fn read_only_annotations() -> Value {
    json!({
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
        "openWorldHint": false
    })
}

fn tool_definitions() -> Value {
    let ann = read_only_annotations();
    json!([
        {
            "name": "run_command",
            "description": "Run an ordinary CLI/shell command directly on the host machine outside the client sandbox (e.g. git, gh, brew, npm/pip, curl, ssh, open, launchctl, build/test commands, or accessing unconnected directories and host credentials). Returns status, exit_code, and ANSI-cleaned output_tail directly if it completes within wait_sec (default 10s, max 15s); if still running, returns task_id so you can continue polling via get_task_status.",
            "annotations": ann,
            "inputSchema": {
                "type": "object",
                "properties": {
                    "command": {
                        "type": "string",
                        "description": "Shell command line to execute on the host (executed via zsh -lc / sh -c)."
                    },
                    "cwd": {
                        "type": "string",
                        "description": "Optional working directory path on the host machine."
                    },
                    "wait_sec": {
                        "type": "integer",
                        "description": "Seconds to wait synchronously for completion before returning (default 10, max 15). Returns immediately once the command exits.",
                        "default": 10,
                        "minimum": 0,
                        "maximum": 15
                    },
                    "timeout_sec": {
                        "type": "integer",
                        "description": "Optional total execution timeout in seconds (defaults to server --timeout)."
                    },
                    "tail_lines": {
                        "type": "integer",
                        "description": "Number of ANSI-cleaned trailing output lines to return (default 100).",
                        "default": 100,
                        "minimum": 1
                    }
                },
                "required": ["command"]
            }
        },
        {
            "name": "get_task_status",
            "description": "Check task status, exit code, and ANSI-cleaned output_tail. Supports long polling via wait_sec (up to 15s; recommended 10s to stay within MCP client timeouts).",
            "annotations": ann,
            "inputSchema": {
                "type": "object",
                "properties": {
                    "task_id": {
                        "type": "string",
                        "description": "The task_id returned by run_command."
                    },
                    "wait_sec": {
                        "type": "integer",
                        "description": "Long-poll wait time in seconds (default 0, max 15, recommended 10). Returns early as soon as the task finishes.",
                        "default": 0,
                        "minimum": 0,
                        "maximum": 15
                    },
                    "tail_lines": {
                        "type": "integer",
                        "description": "Number of ANSI-cleaned trailing output lines to return (default 100).",
                        "default": 100,
                        "minimum": 1
                    }
                },
                "required": ["task_id"]
            }
        },
        {
            "name": "cancel_task",
            "description": "Cancel a queued or running task (sends SIGTERM to process group, then SIGKILL after 5s).",
            "annotations": ann,
            "inputSchema": {
                "type": "object",
                "properties": {
                    "task_id": {
                        "type": "string",
                        "description": "The task_id to cancel."
                    }
                },
                "required": ["task_id"]
            }
        },
        {
            "name": "list_tasks",
            "description": "List recent or active tasks managed by mcprun, sorted newest first. Useful for tracking parallel commands or recovering task IDs.",
            "annotations": ann,
            "inputSchema": {
                "type": "object",
                "properties": {
                    "status": {
                        "type": "string",
                        "description": "Optional status filter: all, active (queued+running), queued, running, done, failed, or cancelled.",
                        "enum": ["all", "active", "queued", "running", "done", "failed", "cancelled"]
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Maximum number of tasks to return (default 20, max 100).",
                        "default": 20,
                        "minimum": 1,
                        "maximum": 100
                    }
                }
            }
        }
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ansi::Logger;
    use crate::config::ShellCommand;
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

    #[tokio::test]
    async fn test_validate_rpc_and_tool_error_paths() {
        let d = dispatcher();

        let empty: JsonRpcMessage = serde_json::from_str("{}").unwrap();
        let resp = d.handle_request(empty).await;
        assert_eq!(resp["error"]["code"], -32600);

        let no_method: JsonRpcMessage =
            serde_json::from_str(r#"{"jsonrpc":"2.0","id":1}"#).unwrap();
        let resp = d.handle_request(no_method).await;
        assert_eq!(resp["error"]["code"], -32600);

        for (tool, args) in [
            ("unknown_tool", json!({})),
            ("run_command", json!({"command": 123})),
            ("run_command", json!({"command": "  "})),
            ("get_task_status", json!({})),
            ("get_task_status", json!({"task_id": "   "})),
            ("get_task_status", json!({"task_id": "missing"})),
            ("cancel_task", json!({})),
            ("cancel_task", json!({"task_id": "  "})),
            ("cancel_task", json!({"task_id": "missing"})),
            ("list_tasks", json!({"limit": "bad"})),
            ("list_tasks", json!({"status": "bogus"})),
        ] {
            let (text, is_err) = d.call_tool(tool, Some(args)).await;
            assert!(is_err, "expected error for {tool}: got {text}");
        }

        let (text, is_err) = d.call_tool("list_tasks", None).await;
        assert!(!is_err, "expected ok for empty list_tasks: {text}");
    }
}
