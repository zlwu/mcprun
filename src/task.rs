use crate::ansi::{
    DEFAULT_RING_CAPACITY, Logger, RingBuffer, format_duration_brief, short_preview,
};
use crate::config::{ShellCommand, TailLines, WaitSec, generate_id};
use crate::json::JsonValue;
use crate::safety::CommandFilter;
use crate::sync::{Semaphore, SemaphorePermit};
use crate::time::Timestamp;
use std::collections::HashMap;
use std::io::Read;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

pub const DEFAULT_LIST_LIMIT: usize = 20;
pub const MAX_LIST_LIMIT: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStatus {
    Queued,
    Running,
    Done,
    Failed,
    Cancelled,
}

impl TaskStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Failed | Self::Cancelled)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStatusFilter {
    All,
    Active,
    Exact(TaskStatus),
}

impl TaskStatusFilter {
    pub fn parse(raw: Option<&str>) -> Result<Self, String> {
        let norm = raw.map(str::trim).unwrap_or("").to_ascii_lowercase();
        match norm.as_str() {
            "" | "all" => Ok(Self::All),
            "active" => Ok(Self::Active),
            "queued" => Ok(Self::Exact(TaskStatus::Queued)),
            "running" => Ok(Self::Exact(TaskStatus::Running)),
            "done" => Ok(Self::Exact(TaskStatus::Done)),
            "failed" => Ok(Self::Exact(TaskStatus::Failed)),
            "cancelled" => Ok(Self::Exact(TaskStatus::Cancelled)),
            other => Err(format!(
                "invalid status filter {other:?}: must be one of all, active, queued, running, done, failed, cancelled"
            )),
        }
    }

    pub fn matches(self, status: TaskStatus) -> bool {
        match self {
            Self::All => true,
            Self::Active => !status.is_terminal(),
            Self::Exact(target) => status == target,
        }
    }
}

#[derive(Debug, Clone)]
pub struct TaskRecord {
    pub seq: u64,
    pub task_id: String,
    pub command: String,
    pub cwd: String,
    pub status: TaskStatus,
    pub pid: Option<u32>,
    pub exit_code: Option<i32>,
    pub created_at: Timestamp,
    pub started_at: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
    pub error: Option<String>,
}

impl TaskRecord {
    pub fn push_json_fields(&self, pairs: &mut Vec<(String, JsonValue)>) {
        pairs.push(("seq".to_string(), JsonValue::UInt(self.seq)));
        pairs.push(("task_id".to_string(), JsonValue::Str(self.task_id.clone())));
        pairs.push(("command".to_string(), JsonValue::Str(self.command.clone())));
        pairs.push(("cwd".to_string(), JsonValue::Str(self.cwd.clone())));
        pairs.push((
            "status".to_string(),
            JsonValue::Str(self.status.as_str().to_string()),
        ));
        pairs.push((
            "pid".to_string(),
            self.pid
                .map_or(JsonValue::Null, |p| JsonValue::UInt(u64::from(p))),
        ));
        pairs.push((
            "exit_code".to_string(),
            self.exit_code
                .map_or(JsonValue::Null, |c| JsonValue::Int(i64::from(c))),
        ));
        pairs.push((
            "created_at".to_string(),
            JsonValue::Str(self.created_at.format_rfc3339()),
        ));
        if let Some(s) = self.started_at {
            pairs.push(("started_at".to_string(), JsonValue::Str(s.format_rfc3339())));
        }
        if let Some(f) = self.finished_at {
            pairs.push(("finished_at".to_string(), JsonValue::Str(f.format_rfc3339())));
        }
        if let Some(ref e) = self.error {
            pairs.push(("error".to_string(), JsonValue::Str(e.clone())));
        }
    }

    pub fn to_json(&self) -> JsonValue {
        let mut pairs = Vec::with_capacity(11);
        self.push_json_fields(&mut pairs);
        JsonValue::Object(pairs)
    }
}

#[derive(Debug, Clone)]
pub struct TaskStatusResponse {
    pub record: TaskRecord,
    pub output_tail: String,
    pub truncated: bool,
}

impl TaskStatusResponse {
    pub fn to_json(&self) -> JsonValue {
        let mut pairs = Vec::with_capacity(13);
        self.record.push_json_fields(&mut pairs);
        pairs.push((
            "output_tail".to_string(),
            JsonValue::Str(self.output_tail.clone()),
        ));
        pairs.push(("truncated".to_string(), JsonValue::Bool(self.truncated)));
        JsonValue::Object(pairs)
    }
}

#[derive(Debug, Clone)]
pub struct RunCommandResponse {
    pub status: TaskStatus,
    pub exit_code: Option<i32>,
    pub duration_ms: Option<u64>,
    pub output_tail: String,
    pub truncated: bool,
    pub error: Option<String>,
    pub task_id: Option<String>,
}

impl RunCommandResponse {
    /// Builds a compact response for `run_command`, keeping `task_id` only when follow-up may be needed.
    pub fn from_status(resp: TaskStatusResponse, max_bytes: usize) -> Self {
        let (output_tail, byte_truncated) =
            crate::ansi::cap_output_bytes(&resp.output_tail, max_bytes);
        let truncated = resp.truncated || byte_truncated;
        let duration_ms = resp
            .record
            .started_at
            .zip(resp.record.finished_at)
            .map(|(s, f)| f.elapsed_since(s).as_millis() as u64);
        let needs_follow_up = !resp.record.status.is_terminal()
            || resp.record.exit_code.is_some_and(|c| c != 0)
            || resp.record.error.is_some()
            || truncated;
        Self {
            status: resp.record.status,
            exit_code: resp.record.exit_code,
            duration_ms,
            output_tail,
            truncated,
            error: resp.record.error,
            task_id: needs_follow_up.then_some(resp.record.task_id),
        }
    }

    pub fn to_json(&self) -> JsonValue {
        let mut pairs = Vec::with_capacity(7);
        pairs.push((
            "status".to_string(),
            JsonValue::Str(self.status.as_str().to_string()),
        ));
        if let Some(code) = self.exit_code {
            pairs.push(("exit_code".to_string(), JsonValue::Int(i64::from(code))));
        }
        if let Some(ms) = self.duration_ms {
            pairs.push(("duration_ms".to_string(), JsonValue::UInt(ms)));
        }
        if !self.output_tail.is_empty() {
            pairs.push((
                "output_tail".to_string(),
                JsonValue::Str(self.output_tail.clone()),
            ));
        }
        pairs.push(("truncated".to_string(), JsonValue::Bool(self.truncated)));
        if let Some(ref err) = self.error {
            pairs.push(("error".to_string(), JsonValue::Str(err.clone())));
        }
        if let Some(ref tid) = self.task_id {
            pairs.push(("task_id".to_string(), JsonValue::Str(tid.clone())));
        }
        JsonValue::Object(pairs)
    }
}

#[derive(Debug, Clone)]
pub struct CancelResponse {
    pub task_id: String,
    pub status: TaskStatus,
    pub message: String,
}

impl CancelResponse {
    pub fn to_json(&self) -> JsonValue {
        JsonValue::object(vec![
            ("task_id", JsonValue::Str(self.task_id.clone())),
            ("status", JsonValue::Str(self.status.as_str().to_string())),
            ("message", JsonValue::Str(self.message.clone())),
        ])
    }
}

#[derive(Debug, Clone)]
pub struct TaskListResponse {
    pub tasks: Vec<TaskRecord>,
}

impl TaskListResponse {
    pub fn to_json(&self) -> JsonValue {
        JsonValue::object(vec![(
            "tasks",
            JsonValue::Array(self.tasks.iter().map(TaskRecord::to_json).collect()),
        )])
    }
}

#[derive(Debug, Clone)]
pub struct HealthResponse {
    pub status: &'static str,
    pub pid: u32,
    pub started_at: Timestamp,
    pub uptime_sec: i64,
    pub active_tasks: usize,
    pub total_tasks: usize,
}

impl HealthResponse {
    pub fn to_json(&self) -> JsonValue {
        JsonValue::object(vec![
            ("status", JsonValue::Str(self.status.to_string())),
            ("pid", JsonValue::UInt(u64::from(self.pid))),
            (
                "started_at",
                JsonValue::Str(self.started_at.format_rfc3339()),
            ),
            ("uptime_sec", JsonValue::Int(self.uptime_sec)),
            ("active_tasks", JsonValue::UInt(self.active_tasks as u64)),
            ("total_tasks", JsonValue::UInt(self.total_tasks as u64)),
        ])
    }
}

#[derive(Debug, Clone)]
pub struct RunCommandInput {
    pub command: String,
    pub cwd: Option<String>,
    pub wait_sec: WaitSec,
    pub timeout_sec: Option<u64>,
    pub tail_lines: TailLines,
}

#[derive(Debug, Clone)]
pub struct TaskConfig {
    pub shell: ShellCommand,
    pub default_timeout_sec: u64,
    pub max_concurrent: usize,
    pub max_tasks: usize,
    pub task_ttl: Duration,
    pub filter: CommandFilter,
    pub logger: Logger,
    pub verbose: bool,
}

#[derive(Debug, Clone)]
struct TaskMeta {
    seq: u64,
    task_id: String,
    command: String,
    cwd: String,
    created_at: Timestamp,
}

#[derive(Debug, Clone)]
enum TaskState {
    Queued,
    Running {
        pid: Option<u32>,
        started_at: Timestamp,
    },
    Finished {
        status: TaskStatus,
        pid: Option<u32>,
        exit_code: i32,
        started_at: Option<Timestamp>,
        finished_at: Timestamp,
        error: Option<String>,
    },
}

impl TaskState {
    fn status(&self) -> TaskStatus {
        match self {
            Self::Queued => TaskStatus::Queued,
            Self::Running { .. } => TaskStatus::Running,
            Self::Finished { status, .. } => *status,
        }
    }

    fn is_terminal(&self) -> bool {
        matches!(self, Self::Finished { .. })
    }
}

struct TaskNotify {
    cancelled: bool,
    exited: Option<std::io::Result<ExitStatus>>,
    done: bool,
}

struct TaskEntry {
    meta: TaskMeta,
    state: Mutex<TaskState>,
    output: Arc<Mutex<RingBuffer>>,
    notify: Arc<(Mutex<TaskNotify>, Condvar)>,
}

impl TaskEntry {
    fn new(meta: TaskMeta) -> Self {
        Self {
            meta,
            state: Mutex::new(TaskState::Queued),
            output: Arc::new(Mutex::new(RingBuffer::new(DEFAULT_RING_CAPACITY))),
            notify: Arc::new((
                Mutex::new(TaskNotify {
                    cancelled: false,
                    exited: None,
                    done: false,
                }),
                Condvar::new(),
            )),
        }
    }

    fn is_cancelled(&self) -> bool {
        self.notify.0.lock().unwrap().cancelled
    }

    fn update_notify(&self, update: impl FnOnce(&mut TaskNotify)) {
        let (lock, cvar) = &*self.notify;
        update(&mut lock.lock().unwrap());
        cvar.notify_all();
    }

    fn mark_cancelled(&self) {
        self.update_notify(|n| n.cancelled = true);
    }

    fn mark_done(&self) {
        self.update_notify(|n| n.done = true);
    }

    fn wait_done(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let (lock, cvar) = &*self.notify;
        let mut guard = lock.lock().unwrap();
        while !guard.done {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (g, res) = cvar.wait_timeout(guard, rem).unwrap();
            guard = g;
            if res.timed_out() {
                break;
            }
        }
        guard.done
    }
    fn snapshot(&self) -> TaskRecord {
        let state = self.state.lock().unwrap().clone();
        match state {
            TaskState::Queued => TaskRecord {
                seq: self.meta.seq,
                task_id: self.meta.task_id.clone(),
                command: self.meta.command.clone(),
                cwd: self.meta.cwd.clone(),
                status: TaskStatus::Queued,
                pid: None,
                exit_code: None,
                created_at: self.meta.created_at,
                started_at: None,
                finished_at: None,
                error: None,
            },
            TaskState::Running { pid, started_at } => TaskRecord {
                seq: self.meta.seq,
                task_id: self.meta.task_id.clone(),
                command: self.meta.command.clone(),
                cwd: self.meta.cwd.clone(),
                status: TaskStatus::Running,
                pid,
                exit_code: None,
                created_at: self.meta.created_at,
                started_at: Some(started_at),
                finished_at: None,
                error: None,
            },
            TaskState::Finished {
                status,
                pid,
                exit_code,
                started_at,
                finished_at,
                error,
            } => TaskRecord {
                seq: self.meta.seq,
                task_id: self.meta.task_id.clone(),
                command: self.meta.command.clone(),
                cwd: self.meta.cwd.clone(),
                status,
                pid,
                exit_code: Some(exit_code),
                created_at: self.meta.created_at,
                started_at,
                finished_at: Some(finished_at),
                error,
            },
        }
    }

    fn finish_before_run(&self, status: TaskStatus, exit_code: i32, started_at: Option<Timestamp>, error: String) {
        let mut st = self.state.lock().unwrap();
        *st = TaskState::Finished {
            status,
            pid: None,
            exit_code,
            started_at,
            finished_at: Timestamp::now(),
            error: Some(error),
        };
    }
}

#[derive(Debug)]
pub enum TaskOutcome {
    Exited(std::io::Result<ExitStatus>),
    Cancelled(std::io::Result<ExitStatus>),
    TimedOut(std::io::Result<ExitStatus>),
}

pub struct TaskManager {
    tasks: RwLock<HashMap<String, Arc<TaskEntry>>>,
    next_seq: AtomicU64,
    run_sem: Semaphore,
    filter: CommandFilter,
    shell: ShellCommand,
    default_timeout_sec: u64,
    max_tasks: usize,
    task_ttl: Duration,
    started_at: Timestamp,
    started_instant: Instant,
    last_activity_ms: AtomicU64,
    logger: Logger,
    verbose: bool,
}

impl TaskManager {
    pub fn new(config: TaskConfig) -> Self {
        Self {
            tasks: RwLock::new(HashMap::new()),
            next_seq: AtomicU64::new(0),
            run_sem: Semaphore::new(config.max_concurrent.max(1)),
            filter: config.filter,
            shell: config.shell,
            default_timeout_sec: config.default_timeout_sec.max(1),
            max_tasks: config.max_tasks,
            task_ttl: config.task_ttl,
            started_at: Timestamp::now(),
            started_instant: Instant::now(),
            last_activity_ms: AtomicU64::new(0),
            logger: config.logger,
            verbose: config.verbose,
        }
    }

    pub fn shell(&self) -> &ShellCommand {
        &self.shell
    }

    pub fn touch_activity(&self) {
        let elapsed_ms = self.started_instant.elapsed().as_millis() as u64;
        self.last_activity_ms.store(elapsed_ms, Ordering::Relaxed);
    }

    pub fn idle_duration(&self) -> Duration {
        let now_ms = self.started_instant.elapsed().as_millis() as u64;
        let last_ms = self.last_activity_ms.load(Ordering::Relaxed);
        Duration::from_millis(now_ms.saturating_sub(last_ms))
    }

    fn get_entry(&self, task_id: &str) -> Result<Arc<TaskEntry>, String> {
        self.tasks
            .read()
            .unwrap()
            .get(task_id)
            .cloned()
            .ok_or_else(|| format!("task not found: {task_id}"))
    }

    pub fn run_command(
        self: &Arc<Self>,
        req: RunCommandInput,
    ) -> Result<TaskStatusResponse, String> {
        self.touch_activity();

        let cmd_trimmed = req.command.trim();
        if cmd_trimmed.is_empty() {
            return Err("command is required".to_string());
        }
        self.filter.check(cmd_trimmed)?;

        let cwd = canonicalize_cwd(req.cwd.as_deref())?;
        let timeout_sec = req
            .timeout_sec
            .filter(|&n| n > 0)
            .unwrap_or(self.default_timeout_sec);

        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let task_id = generate_id("task");
        let cmd_owned = cmd_trimmed.to_string();

        let entry = Arc::new(TaskEntry::new(TaskMeta {
            seq,
            task_id: task_id.clone(),
            command: cmd_owned.clone(),
            cwd: cwd.clone(),
            created_at: Timestamp::now(),
        }));

        self.tasks
            .write()
            .unwrap()
            .insert(task_id.clone(), Arc::clone(&entry));

        let preview_limit = if self.verbose { 200 } else { 60 };
        self.logger.log_event(
            &self.logger.magenta("▸ CLI   "),
            "run_command",
            Some(seq),
            &format!(
                "{} · {:?}",
                self.logger.dim(&cwd),
                short_preview(&cmd_owned, preview_limit)
            ),
        );

        let mgr = Arc::clone(self);
        std::thread::spawn(move || {
            mgr.execute_task(entry, cmd_owned, cwd, timeout_sec);
        });

        self.get_task_status(&task_id, req.wait_sec, req.tail_lines)
    }

    fn execute_task(
        self: Arc<Self>,
        entry: Arc<TaskEntry>,
        command: String,
        cwd: String,
        timeout_sec: u64,
    ) {
        struct DoneGuard(Arc<TaskEntry>, Arc<TaskManager>);
        impl Drop for DoneGuard {
            fn drop(&mut self) {
                self.0.mark_done();
                self.1.touch_activity();
            }
        }
        let _guard = DoneGuard(Arc::clone(&entry), Arc::clone(&self));

        let Some(_permit) = self.acquire_slot(&entry) else {
            return;
        };

        let started_at = Timestamp::now();
        let start_inst = Instant::now();
        let mut child = match self.spawn_shell_child(&command, &cwd) {
            Ok(c) => c,
            Err(err) => {
                entry.finish_before_run(TaskStatus::Failed, -1, Some(started_at), err);
                return;
            }
        };

        let pid = child.id();
        *entry.state.lock().unwrap() = TaskState::Running {
            pid: (pid > 0).then_some(pid),
            started_at,
        };

        let pipe_handles = [
            child
                .stdout
                .take()
                .map(|out| spawn_pipe_drain(out, Arc::clone(&entry.output))),
            child
                .stderr
                .take()
                .map(|err| spawn_pipe_drain(err, Arc::clone(&entry.output))),
        ];

        let wait_notify = Arc::clone(&entry.notify);
        let waiter_handle = std::thread::spawn(move || {
            let res = child.wait();
            let (lock, cvar) = &*wait_notify;
            lock.lock().unwrap().exited = Some(res);
            cvar.notify_all();
        });

        let outcome = wait_child_outcome(pid, &entry.notify, timeout_sec, &entry.output);
        let _ = waiter_handle.join();
        drain_pipe_handles(pipe_handles);

        let (status, exit_code, error) = classify_outcome(outcome, timeout_sec);
        let finished_at = Timestamp::now();
        *entry.state.lock().unwrap() = TaskState::Finished {
            status,
            pid: (pid > 0).then_some(pid),
            exit_code,
            started_at: Some(started_at),
            finished_at,
            error: error.clone(),
        };

        self.log_completion(
            entry.meta.seq,
            status,
            exit_code,
            error.as_deref(),
            start_inst.elapsed(),
        );
    }

    fn acquire_slot(&self, entry: &TaskEntry) -> Option<SemaphorePermit> {
        let permit = self.run_sem.acquire_unless(|| entry.is_cancelled());
        if permit.is_none() {
            entry.finish_before_run(
                TaskStatus::Cancelled,
                -1,
                None,
                "task cancelled while queued".to_string(),
            );
        }
        permit
    }

    fn spawn_shell_child(&self, command: &str, cwd: &str) -> Result<Child, String> {
        let mut cmd = Command::new(&self.shell.bin);
        cmd.arg(&self.shell.flag)
            .arg(command)
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        // Place the shell in its own process group so cancel/timeout cleans up child trees.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }

        cmd.spawn()
            .map_err(|e| format!("spawn {} failed: {e}", self.shell.bin))
    }

    fn log_completion(
        &self,
        seq: u64,
        status: TaskStatus,
        exit_code: i32,
        error: Option<&str>,
        elapsed: Duration,
    ) {
        let badge = match status {
            TaskStatus::Done => self.logger.green("✓ done  "),
            TaskStatus::Failed => self.logger.red("✗ failed"),
            TaskStatus::Cancelled => self.logger.dim("○ cancel"),
            _ => self.logger.dim("• state "),
        };
        let err_suffix = match error {
            Some(e) => format!(
                " · {}",
                self.logger.red(&format!("error={:?}", short_preview(e, 80)))
            ),
            None => String::new(),
        };
        self.logger.log_event(
            &badge,
            "run_command",
            Some(seq),
            &format!(
                "{}{}",
                self.logger.dim(&format!(
                    "exit={exit_code} · elapsed={}",
                    format_duration_brief(elapsed)
                )),
                err_suffix
            ),
        );
    }

    pub fn get_task_status(
        &self,
        task_id: &str,
        wait_sec: WaitSec,
        tail_lines: TailLines,
    ) -> Result<TaskStatusResponse, String> {
        self.touch_activity();
        let entry = self.get_entry(task_id)?;

        let wait_secs = wait_sec.as_secs();
        if wait_secs > 0 {
            entry.wait_done(Duration::from_secs(wait_secs));
        }

        let record = entry.snapshot();
        let (output_tail, truncated) = entry.output.lock().unwrap().read_tail(tail_lines.get());

        Ok(TaskStatusResponse {
            record,
            output_tail,
            truncated,
        })
    }

    pub fn cancel_task(&self, task_id: &str) -> Result<CancelResponse, String> {
        self.touch_activity();
        let entry = self.get_entry(task_id)?;

        let current_status = entry.state.lock().unwrap().status();
        if current_status.is_terminal() {
            return Ok(CancelResponse {
                task_id: task_id.to_string(),
                status: current_status,
                message: "task already in terminal state".to_string(),
            });
        }

        entry.mark_cancelled();
        self.run_sem.notify_all();
        entry.wait_done(Duration::from_secs(6));

        let final_status = entry.state.lock().unwrap().status();
        let message = if final_status.is_terminal() && final_status != TaskStatus::Cancelled {
            "task already in terminal state"
        } else {
            "cancellation requested"
        };
        Ok(CancelResponse {
            task_id: task_id.to_string(),
            status: final_status,
            message: message.to_string(),
        })
    }

    pub fn list_tasks(&self, filter: TaskStatusFilter, limit: usize) -> TaskListResponse {
        self.touch_activity();
        let cap = limit.clamp(1, MAX_LIST_LIMIT);

        let entries: Vec<Arc<TaskEntry>> = self.tasks.read().unwrap().values().cloned().collect();
        let mut records: Vec<TaskRecord> = entries
            .into_iter()
            .filter_map(|entry| {
                let rec = entry.snapshot();
                filter.matches(rec.status).then_some(rec)
            })
            .collect();

        records.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| b.seq.cmp(&a.seq))
        });
        records.truncate(cap);

        TaskListResponse { tasks: records }
    }

    pub fn cancel_all_active(&self, max_wait: Duration) {
        let active: Vec<Arc<TaskEntry>> = {
            let map = self.tasks.read().unwrap();
            map.values()
                .filter(|e| !e.state.lock().unwrap().is_terminal())
                .cloned()
                .collect()
        };
        if active.is_empty() {
            return;
        }

        for entry in &active {
            entry.mark_cancelled();
        }
        self.run_sem.notify_all();

        let deadline = Instant::now() + max_wait;
        for entry in &active {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            entry.wait_done(rem);
        }
    }

    pub fn prune(&self, now: Timestamp) -> usize {
        let mut tasks = self.tasks.write().unwrap();
        let mut terminal_items: Vec<(String, Timestamp, u64)> = Vec::new();
        for (id, entry) in tasks.iter() {
            if let TaskState::Finished { finished_at, .. } = *entry.state.lock().unwrap() {
                terminal_items.push((id.clone(), finished_at, entry.meta.seq));
            }
        }

        let to_remove = select_prune_ids(
            &terminal_items,
            tasks.len(),
            now,
            self.task_ttl,
            self.max_tasks,
        );
        let removed = to_remove.len();
        for id in to_remove {
            tasks.remove(&id);
        }
        removed
    }

    pub fn health(&self) -> HealthResponse {
        let tasks = self.tasks.read().unwrap();
        let total = tasks.len();
        let active = tasks
            .values()
            .filter(|entry| !entry.state.lock().unwrap().is_terminal())
            .count();
        HealthResponse {
            status: "ok",
            pid: std::process::id(),
            started_at: self.started_at,
            uptime_sec: self.started_instant.elapsed().as_secs() as i64,
            active_tasks: active,
            total_tasks: total,
        }
    }
}

fn wait_child_outcome(
    pid: u32,
    notify: &(Mutex<TaskNotify>, Condvar),
    timeout_sec: u64,
    output: &Mutex<RingBuffer>,
) -> TaskOutcome {
    let deadline = Instant::now() + Duration::from_secs(timeout_sec);
    let (lock, cvar) = notify;
    let mut guard = lock.lock().unwrap();
    loop {
        if let Some(res) = guard.exited.take() {
            return TaskOutcome::Exited(res);
        }
        if guard.cancelled {
            drop(guard);
            let msg = format!("\n[mcprun] cancelled, sending SIGTERM to pgid {pid}\n");
            output.lock().unwrap().push(msg.as_bytes());
            return TaskOutcome::Cancelled(terminate_process_group(pid, notify));
        }
        let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
            drop(guard);
            let msg = format!(
                "\n[mcprun] timed out after {timeout_sec}s, sending SIGTERM to pgid {pid}\n"
            );
            output.lock().unwrap().push(msg.as_bytes());
            return TaskOutcome::TimedOut(terminate_process_group(pid, notify));
        };
        let (g, _) = cvar.wait_timeout(guard, rem).unwrap();
        guard = g;
    }
}

type PipeDone = Arc<(Mutex<bool>, Condvar)>;

fn drain_pipe_handles(handles: [Option<PipeDone>; 2]) {
    let deadline = Instant::now() + Duration::from_millis(500);
    for sig in handles.into_iter().flatten() {
        let (lock, cvar) = &*sig;
        let mut done = lock.lock().unwrap();
        while !*done {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (g, res) = cvar.wait_timeout(done, rem).unwrap();
            done = g;
            if res.timed_out() {
                break;
            }
        }
    }
}

pub fn classify_outcome(outcome: TaskOutcome, timeout_sec: u64) -> (TaskStatus, i32, Option<String>) {
    match outcome {
        TaskOutcome::Exited(Ok(st)) => match st.code() {
            Some(0) => (TaskStatus::Done, 0, None),
            Some(code) => (TaskStatus::Failed, code, Some(format!("exit status {code}"))),
            None => {
                let err = st
                    .signal()
                    .map(|sig| format!("killed by signal {sig}"))
                    .unwrap_or_else(|| "terminated by signal".to_string());
                (TaskStatus::Failed, -1, Some(err))
            }
        },
        TaskOutcome::Exited(Err(e)) => (TaskStatus::Failed, -1, Some(format!("wait error: {e}"))),
        TaskOutcome::Cancelled(res) => {
            let code = res.ok().and_then(|s| s.code()).unwrap_or(-1);
            (
                TaskStatus::Cancelled,
                code,
                Some("task cancelled".to_string()),
            )
        }
        TaskOutcome::TimedOut(res) => {
            let code = res.ok().and_then(|s| s.code()).unwrap_or(-1);
            (
                TaskStatus::Failed,
                code,
                Some(format!("task timed out after {timeout_sec}s")),
            )
        }
    }
}

pub fn select_prune_ids(
    items: &[(String, Timestamp, u64)],
    total_count: usize,
    now: Timestamp,
    task_ttl: Duration,
    max_tasks: usize,
) -> Vec<String> {
    let mut to_remove = Vec::new();
    let mut kept = Vec::new();

    for (id, fin, seq) in items {
        if !task_ttl.is_zero() && now.elapsed_since(*fin) >= task_ttl {
            to_remove.push(id.clone());
        } else {
            kept.push((id.clone(), *fin, *seq));
        }
    }

    let remaining = total_count.saturating_sub(to_remove.len());
    if max_tasks > 0 && remaining > max_tasks {
        kept.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)));
        let overflow = remaining - max_tasks;
        for (id, _, _) in kept.into_iter().take(overflow) {
            to_remove.push(id);
        }
    }
    to_remove
}

fn spawn_pipe_drain<R: Read + Send + 'static>(
    mut reader: R,
    output: Arc<Mutex<RingBuffer>>,
) -> PipeDone {
    let sig = Arc::new((Mutex::new(false), Condvar::new()));
    let sig_clone = Arc::clone(&sig);
    std::thread::spawn(move || {
        struct DoneFlag(PipeDone);
        impl Drop for DoneFlag {
            fn drop(&mut self) {
                *self.0.0.lock().unwrap() = true;
                self.0.1.notify_all();
            }
        }
        let _done = DoneFlag(sig_clone);
        let mut buf = [0u8; 4096];
        loop {
            match reader.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    output.lock().unwrap().push(&buf[..n]);
                }
            }
        }
    });
    sig
}

fn wait_exit_with_timeout(
    notify: &(Mutex<TaskNotify>, Condvar),
    timeout: Option<Duration>,
) -> Option<std::io::Result<ExitStatus>> {
    let (lock, cvar) = notify;
    let deadline = timeout.map(|t| Instant::now() + t);
    let mut guard = lock.lock().unwrap();
    loop {
        if let Some(res) = guard.exited.take() {
            return Some(res);
        }
        if let Some(dl) = deadline {
            let rem = dl.checked_duration_since(Instant::now())?;
            let (g, _) = cvar.wait_timeout(guard, rem).unwrap();
            guard = g;
        } else {
            guard = cvar.wait(guard).unwrap();
        }
    }
}

fn terminate_process_group(
    pid: u32,
    notify: &(Mutex<TaskNotify>, Condvar),
) -> std::io::Result<ExitStatus> {
    if pid == 0 {
        return wait_exit_with_timeout(notify, None).unwrap();
    }
    let pgid = -(pid as libc::pid_t);
    unsafe {
        libc::kill(pgid, libc::SIGTERM);
    }
    if let Some(res) = wait_exit_with_timeout(notify, Some(Duration::from_secs(5))) {
        return res;
    }
    unsafe {
        libc::kill(pgid, libc::SIGKILL);
    }
    wait_exit_with_timeout(notify, None).unwrap()
}

/// Expands an optional raw working directory against `current_dir` and `home`.
pub fn expand_cwd_path(
    raw: Option<&str>,
    current_dir: &Path,
    home: Option<&Path>,
) -> Result<PathBuf, String> {
    let trimmed = raw.map(str::trim).unwrap_or("");
    if trimmed.is_empty() {
        return Ok(current_dir.to_path_buf());
    }
    if trimmed == "~" {
        return home
            .map(Path::to_path_buf)
            .ok_or_else(|| "HOME environment variable is not set".to_string());
    }
    if let Some(rest) = trimmed.strip_prefix("~/") {
        return home
            .map(|h| h.join(rest))
            .ok_or_else(|| "HOME environment variable is not set".to_string());
    }
    let p = Path::new(trimmed);
    Ok(if p.is_absolute() {
        p.to_path_buf()
    } else {
        current_dir.join(p)
    })
}

/// Resolves an optional working directory (`~/` expansion + symlink canonicalization)
/// and verifies that it exists and is a directory.
pub fn canonicalize_cwd(raw: Option<&str>) -> Result<String, String> {
    let cur = std::env::current_dir().map_err(|e| format!("get current_dir failed: {e}"))?;
    let home = std::env::var_os("HOME")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let path = expand_cwd_path(raw, &cur, home.as_deref())?;

    let canon = std::fs::canonicalize(&path)
        .map_err(|e| format!("invalid cwd {:?}: {e}", path.display()))?;
    let meta = std::fs::metadata(&canon)
        .map_err(|e| format!("stat cwd {:?} failed: {e}", canon.display()))?;
    if !meta.is_dir() {
        return Err(format!("cwd {:?} is not a directory", canon.display()));
    }
    Ok(canon.to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_manager(max_concurrent: usize, max_tasks: usize, task_ttl: Duration) -> Arc<TaskManager> {
        Arc::new(TaskManager::new(TaskConfig {
            shell: ShellCommand {
                bin: "/bin/sh".into(),
                flag: "-c".into(),
            },
            default_timeout_sec: 30,
            max_concurrent,
            max_tasks,
            task_ttl,
            filter: CommandFilter::new(false, &[]).unwrap(),
            logger: Logger::disabled(),
            verbose: false,
        }))
    }

    #[test]
    fn test_expand_and_canonicalize_cwd() {
        let cur = Path::new("/tmp/cur");
        let home = Path::new("/Users/tester");
        assert_eq!(expand_cwd_path(None, cur, Some(home)).unwrap(), cur);
        assert_eq!(expand_cwd_path(Some("~"), cur, Some(home)).unwrap(), home);
        assert_eq!(
            expand_cwd_path(Some("~/work"), cur, Some(home)).unwrap(),
            Path::new("/Users/tester/work")
        );
        assert_eq!(
            expand_cwd_path(Some("sub"), cur, Some(home)).unwrap(),
            Path::new("/tmp/cur/sub")
        );
        assert_eq!(
            expand_cwd_path(Some("/var/log"), cur, Some(home)).unwrap(),
            Path::new("/var/log")
        );
        assert!(expand_cwd_path(Some("~"), cur, None).is_err());

        let resolved_cur = canonicalize_cwd(None).unwrap();
        assert!(Path::new(&resolved_cur).is_dir());
        assert!(canonicalize_cwd(Some("~")).is_ok());
        assert!(canonicalize_cwd(Some("/definitely/nonexistent/mcprun/path")).is_err());

        let file_path = std::env::temp_dir().join(format!("mcprun-notdir-{}", std::process::id()));
        std::fs::write(&file_path, b"hi").unwrap();
        let err = canonicalize_cwd(Some(file_path.to_str().unwrap()));
        let _ = std::fs::remove_file(&file_path);
        assert!(err.unwrap_err().contains("not a directory"));
    }

    #[test]
    fn test_task_status_filter_parse() {
        assert_eq!(TaskStatusFilter::parse(None).unwrap(), TaskStatusFilter::All);
        assert_eq!(
            TaskStatusFilter::parse(Some("all")).unwrap(),
            TaskStatusFilter::All
        );
        assert_eq!(
            TaskStatusFilter::parse(Some("ACTIVE")).unwrap(),
            TaskStatusFilter::Active
        );
        assert_eq!(
            TaskStatusFilter::parse(Some("queued")).unwrap(),
            TaskStatusFilter::Exact(TaskStatus::Queued)
        );
        assert_eq!(
            TaskStatusFilter::parse(Some("running")).unwrap(),
            TaskStatusFilter::Exact(TaskStatus::Running)
        );
        assert_eq!(
            TaskStatusFilter::parse(Some("done")).unwrap(),
            TaskStatusFilter::Exact(TaskStatus::Done)
        );
        assert_eq!(
            TaskStatusFilter::parse(Some("failed")).unwrap(),
            TaskStatusFilter::Exact(TaskStatus::Failed)
        );
        assert_eq!(
            TaskStatusFilter::parse(Some("cancelled")).unwrap(),
            TaskStatusFilter::Exact(TaskStatus::Cancelled)
        );
        assert!(TaskStatusFilter::parse(Some("runningg")).is_err());
    }

    #[test]
    fn test_classify_outcome() {
        let zero = ExitStatus::from_raw(0);
        assert_eq!(
            classify_outcome(TaskOutcome::Exited(Ok(zero)), 10),
            (TaskStatus::Done, 0, None)
        );

        let nonzero = ExitStatus::from_raw(2 << 8);
        assert_eq!(
            classify_outcome(TaskOutcome::Exited(Ok(nonzero)), 10),
            (TaskStatus::Failed, 2, Some("exit status 2".into()))
        );

        let signaled = ExitStatus::from_raw(9);
        assert_eq!(
            classify_outcome(TaskOutcome::Exited(Ok(signaled)), 10),
            (TaskStatus::Failed, -1, Some("killed by signal 9".into()))
        );

        assert_eq!(
            classify_outcome(
                TaskOutcome::Exited(Err(std::io::Error::other("boom"))),
                10
            ),
            (TaskStatus::Failed, -1, Some("wait error: boom".into()))
        );
        assert_eq!(
            classify_outcome(TaskOutcome::Cancelled(Ok(nonzero)), 10),
            (TaskStatus::Cancelled, 2, Some("task cancelled".into()))
        );
        assert_eq!(
            classify_outcome(TaskOutcome::TimedOut(Ok(nonzero)), 7),
            (
                TaskStatus::Failed,
                2,
                Some("task timed out after 7s".into())
            )
        );
    }

    #[test]
    fn test_prune_ttl_and_max_tasks() {
        let mgr = test_manager(4, 2, Duration::from_secs(60));
        let now = Timestamp::now();
        for i in 1..=4u64 {
            let finished = if i == 1 {
                now.sub_duration(Duration::from_secs(120))
            } else {
                now.sub_duration(Duration::from_secs(10 - i))
            };
            let entry = Arc::new(TaskEntry {
                meta: TaskMeta {
                    seq: i,
                    task_id: format!("task-{i}"),
                    command: "true".into(),
                    cwd: "/tmp".into(),
                    created_at: finished,
                },
                state: Mutex::new(TaskState::Finished {
                    status: TaskStatus::Done,
                    pid: None,
                    exit_code: 0,
                    started_at: Some(finished),
                    finished_at: finished,
                    error: None,
                }),
                output: Arc::new(Mutex::new(RingBuffer::new(1024))),
                notify: Arc::new((
                    Mutex::new(TaskNotify {
                        cancelled: false,
                        exited: None,
                        done: true,
                    }),
                    Condvar::new(),
                )),
            });
            mgr.tasks.write().unwrap().insert(format!("task-{i}"), entry);
        }

        let removed = mgr.prune(now);
        assert_eq!(removed, 2);
        let tasks = mgr.tasks.read().unwrap();
        assert!(tasks.contains_key("task-3"));
        assert!(tasks.contains_key("task-4"));
        assert!(!tasks.contains_key("task-1"));
        assert!(!tasks.contains_key("task-2"));
    }

    #[test]
    fn test_timeout_queued_cancel_and_cancel_all_active() {
        // 1. Timeout kills process group and marks Failed
        let mgr = test_manager(4, 50, Duration::from_secs(60));
        let res = mgr
            .run_command(RunCommandInput {
                command: "sleep 10".into(),
                cwd: None,
                wait_sec: WaitSec::from_opt(Some(5), 5),
                timeout_sec: Some(1),
                tail_lines: TailLines::from_opt(None),
            })
            .unwrap();
        assert_eq!(res.record.status, TaskStatus::Failed);
        assert!(res.record.error.unwrap().contains("timed out"));

        // 2. Cancel while queued (max_concurrent = 1)
        let seq_mgr = test_manager(1, 50, Duration::from_secs(60));
        let first = seq_mgr
            .run_command(RunCommandInput {
                command: "sleep 5".into(),
                cwd: None,
                wait_sec: WaitSec::from_opt(Some(0), 0),
                timeout_sec: None,
                tail_lines: TailLines::from_opt(None),
            })
            .unwrap();
        // Give first task a moment to acquire the single slot
        std::thread::sleep(Duration::from_millis(60));

        let second = seq_mgr
            .run_command(RunCommandInput {
                command: "echo should-not-run".into(),
                cwd: None,
                wait_sec: WaitSec::from_opt(Some(0), 0),
                timeout_sec: None,
                tail_lines: TailLines::from_opt(None),
            })
            .unwrap();
        assert_eq!(second.record.status, TaskStatus::Queued);

        let cancelled = seq_mgr.cancel_task(&second.record.task_id).unwrap();
        assert_eq!(cancelled.status, TaskStatus::Cancelled);

        // 3. cancel_all_active terminates remaining running task
        seq_mgr.cancel_all_active(Duration::from_secs(4));
        let first_after = seq_mgr
            .get_task_status(
                &first.record.task_id,
                WaitSec::from_opt(Some(0), 0),
                TailLines::from_opt(None),
            )
            .unwrap();
        assert_eq!(first_after.record.status, TaskStatus::Cancelled);
        assert!(first_after.record.pid.is_some());
    }

    #[test]
    fn test_run_command_response_compact_and_follow_up_rules() {
        let t0 = Timestamp::from_unix(1_700_000_000, 0);
        let t1 = Timestamp::from_unix(1_700_000_001, 250_000_000);
        let ok_status = TaskStatusResponse {
            record: TaskRecord {
                seq: 7,
                task_id: "task-ok".into(),
                command: "echo hi".into(),
                cwd: "/tmp".into(),
                status: TaskStatus::Done,
                pid: Some(42),
                exit_code: Some(0),
                created_at: t0,
                started_at: Some(t0),
                finished_at: Some(t1),
                error: None,
            },
            output_tail: "hi".into(),
            truncated: false,
        };
        let compact = RunCommandResponse::from_status(ok_status, 12 * 1024).to_json();
        assert_eq!(compact["status"], "done");
        assert_eq!(compact["exit_code"], 0);
        assert_eq!(compact["duration_ms"], 1250);
        assert_eq!(compact["output_tail"], "hi");
        assert_eq!(compact["truncated"], false);
        assert!(compact.get("task_id").is_none());
        assert!(compact.get("seq").is_none());
        assert!(compact.get("command").is_none());
        assert!(compact.get("cwd").is_none());
        assert!(compact.get("pid").is_none());

        // Non-zero exit preserves task_id
        let fail_status = TaskStatusResponse {
            record: TaskRecord {
                seq: 8,
                task_id: "task-fail".into(),
                command: "false".into(),
                cwd: "/tmp".into(),
                status: TaskStatus::Failed,
                pid: Some(43),
                exit_code: Some(2),
                created_at: t0,
                started_at: Some(t0),
                finished_at: Some(t1),
                error: Some("exit status 2".into()),
            },
            output_tail: String::new(),
            truncated: false,
        };
        let fail_json = RunCommandResponse::from_status(fail_status, 12 * 1024).to_json();
        assert_eq!(fail_json["task_id"], "task-fail");
        assert_eq!(fail_json["exit_code"], 2);
        assert_eq!(fail_json["error"], "exit status 2");
        assert!(fail_json.get("output_tail").is_none());

        // Clean exit_code=0 but >12 KiB output preserves task_id and sets truncated=true
        let big_out = "x".repeat(16 * 1024);
        let trunc_status = TaskStatusResponse {
            record: TaskRecord {
                seq: 9,
                task_id: "task-big".into(),
                command: "big".into(),
                cwd: "/tmp".into(),
                status: TaskStatus::Done,
                pid: Some(44),
                exit_code: Some(0),
                created_at: t0,
                started_at: Some(t0),
                finished_at: Some(t1),
                error: None,
            },
            output_tail: big_out,
            truncated: false,
        };
        let trunc_json = RunCommandResponse::from_status(trunc_status, 12 * 1024).to_json();
        assert_eq!(trunc_json["truncated"], true);
        assert_eq!(trunc_json["task_id"], "task-big");
        assert!(trunc_json["output_tail"].as_str().unwrap().len() <= 12 * 1024);

        // Error with exit_code=0 still preserves task_id
        let err_zero_status = TaskStatusResponse {
            record: TaskRecord {
                seq: 10,
                task_id: "task-err0".into(),
                command: "cmd".into(),
                cwd: "/tmp".into(),
                status: TaskStatus::Done,
                pid: Some(45),
                exit_code: Some(0),
                created_at: t0,
                started_at: Some(t0),
                finished_at: Some(t1),
                error: Some("warning".into()),
            },
            output_tail: String::new(),
            truncated: false,
        };
        let err_zero_json = RunCommandResponse::from_status(err_zero_status, 12 * 1024).to_json();
        assert_eq!(err_zero_json["task_id"], "task-err0");
    }
}
