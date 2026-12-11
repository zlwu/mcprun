use std::collections::VecDeque;
use std::time::Duration;

pub const DEFAULT_RING_CAPACITY: usize = 256 * 1024;

fn osc_len(rest: &[u8]) -> Option<usize> {
    let mut i = 1;
    while i < rest.len() {
        if rest[i] == 0x07 {
            return Some(i + 1);
        }
        if rest[i] == 0x1b && rest.get(i + 1) == Some(&b'\\') {
            return Some(i + 2);
        }
        if rest[i] == 0x1b {
            return None;
        }
        i += 1;
    }
    None
}

fn csi_len(rest: &[u8]) -> Option<usize> {
    let mut i = 1;
    while i < rest.len() && matches!(rest[i], b'0'..=b'9' | b';' | b'?') {
        i += 1;
    }
    while i < rest.len() && (0x20..=0x2f).contains(&rest[i]) {
        i += 1;
    }
    (i < rest.len() && (0x40..=0x7e).contains(&rest[i])).then_some(i + 1)
}

fn ansi_escape_len(rest: &[u8]) -> Option<usize> {
    let &next = rest.first()?;
    if next == b']' {
        return osc_len(rest);
    }
    if next == b'[' {
        return csi_len(rest);
    }
    (matches!(next, b'@'..=b'Z' | b'\\' | b'-' | b'_')).then_some(1)
}

fn strip_ansi_escapes(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut copy_from = 0;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b
            && let Some(len) = ansi_escape_len(&bytes[i + 1..])
        {
            out.push_str(&s[copy_from..i]);
            i += 1 + len;
            copy_from = i;
            continue;
        }
        i += 1;
    }
    out.push_str(&s[copy_from..]);
    out
}

/// Removes ANSI escape sequences (OSC, CSI, 2-byte ESC) and normalizes CRLF / `\r` overwrites.
pub fn strip_ansi(s: &str) -> String {
    let stripped = strip_ansi_escapes(s);
    let mut normalized = stripped.replace("\r\n", "\n");
    if normalized.contains('\r') {
        normalized = normalized
            .split('\n')
            .map(|line| match line.rfind('\r') {
                Some(idx) => &line[idx + 1..],
                None => line,
            })
            .collect::<Vec<_>>()
            .join("\n");
    }
    normalized
}

/// Bounded in-memory byte ring buffer that tracks whether older bytes were dropped.
#[derive(Debug)]
pub struct RingBuffer {
    buf: VecDeque<u8>,
    capacity: usize,
    truncated: bool,
}

impl RingBuffer {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            buf: VecDeque::with_capacity(cap.min(16 * 1024)),
            capacity: cap,
            truncated: false,
        }
    }

    pub fn push(&mut self, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        if data.len() >= self.capacity {
            if !self.buf.is_empty() || data.len() > self.capacity {
                self.truncated = true;
            }
            self.buf.clear();
            let start = data.len() - self.capacity;
            self.buf.extend(&data[start..]);
            return;
        }
        let needed = self.buf.len() + data.len();
        if needed > self.capacity {
            let drop_count = needed - self.capacity;
            self.buf.drain(..drop_count);
            self.truncated = true;
        }
        self.buf.extend(data);
    }

    /// Reads the last `tail_lines` lines after ANSI stripping, dropping a potentially split
    /// partial first line when the buffer wrapped and more lines follow.
    pub fn read_tail(&self, tail_lines: usize) -> (String, bool) {
        if self.buf.is_empty() {
            return (String::new(), self.truncated);
        }
        let raw_bytes: Vec<u8> = self.buf.iter().copied().collect();
        let raw_text = String::from_utf8_lossy(&raw_bytes);
        let mut cleaned = strip_ansi(&raw_text);
        if self.truncated
            && let Some(idx) = cleaned.find('\n')
            && idx + 1 < cleaned.len()
        {
            cleaned = cleaned[idx + 1..].to_string();
        }
        let trimmed = cleaned.trim_end_matches('\n');
        if trimmed.is_empty() {
            return (String::new(), self.truncated);
        }
        let limit = tail_lines.max(1);
        let lines: Vec<&str> = trimmed.split('\n').collect();
        let start = lines.len().saturating_sub(limit);
        (lines[start..].join("\n"), self.truncated)
    }
}

/// TTY-aware terminal styling for restrained stderr diagnostics.
#[derive(Debug, Clone, Copy)]
pub struct Logger {
    color: bool,
}

impl Logger {
    pub fn stderr() -> Self {
        Self {
            color: stderr_color_enabled(),
        }
    }

    pub fn disabled() -> Self {
        Self { color: false }
    }

    pub fn with_color(color: bool) -> Self {
        Self { color }
    }

    fn wrap(&self, code: &str, text: &str) -> String {
        if !self.color || text.is_empty() {
            text.to_string()
        } else {
            format!("\x1b[{code}m{text}\x1b[0m")
        }
    }

    pub fn bold(&self, t: &str) -> String {
        self.wrap("1", t)
    }
    pub fn dim(&self, t: &str) -> String {
        self.wrap("2", t)
    }
    pub fn red(&self, t: &str) -> String {
        self.wrap("31", t)
    }
    pub fn bold_red(&self, t: &str) -> String {
        self.wrap("1;31", t)
    }
    pub fn green(&self, t: &str) -> String {
        self.wrap("32", t)
    }
    pub fn bold_green(&self, t: &str) -> String {
        self.wrap("1;32", t)
    }
    pub fn yellow(&self, t: &str) -> String {
        self.wrap("33", t)
    }
    pub fn cyan(&self, t: &str) -> String {
        self.wrap("36", t)
    }
    pub fn magenta(&self, t: &str) -> String {
        self.wrap("35", t)
    }

    pub fn log(&self, msg: &str) {
        let now = crate::time::format_local_hms();
        eprintln!("{}  {}", self.dim(&now), msg);
    }
}

/// Determines whether ANSI color output should be enabled based on env flags and TTY status.
pub fn should_enable_color(
    no_color: Option<&str>,
    term: Option<&str>,
    force_color: Option<&str>,
    is_tty: bool,
) -> bool {
    if no_color.is_some_and(|v| !v.is_empty()) {
        return false;
    }
    if term.is_some_and(|t| t.eq_ignore_ascii_case("dumb")) {
        return false;
    }
    if force_color.is_some_and(|v| {
        let t = v.trim();
        !t.is_empty() && t != "0"
    }) {
        return true;
    }
    is_tty
}

fn stderr_color_enabled() -> bool {
    let no_color = std::env::var("NO_COLOR").ok();
    let term = std::env::var("TERM").ok();
    let force_color = std::env::var("FORCE_COLOR").ok();
    let is_tty = unsafe { libc::isatty(libc::STDERR_FILENO) != 0 };
    should_enable_color(
        no_color.as_deref(),
        term.as_deref(),
        force_color.as_deref(),
        is_tty,
    )
}

pub fn format_duration_brief(d: Duration) -> String {
    let ms = d.as_millis();
    if ms < 1_000 {
        return format!("{ms}ms");
    }
    let tenths = (ms + 50) / 100;
    if tenths < 600 {
        return format!("{}.{}s", tenths / 10, tenths % 10);
    }
    let mins = tenths / 600;
    let rem_tenths = tenths % 600;
    format!("{mins}m{:02}.{}s", rem_tenths / 10, rem_tenths % 10)
}

pub fn short_preview(s: &str, max_chars: usize) -> String {
    let collapsed = s.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = collapsed.chars();
    let head: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{head}...")
    } else {
        head
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_strip_ansi_csi_osc_esc_and_cr() {
        let input = "\x1b]0;title\x07\x1b[32mhello\x1b[0m\r\nstep 1\rstep 2\x1bM!\n";
        assert_eq!(strip_ansi(input), "hello\nstep 2!\n");
        assert_eq!(strip_ansi("\x1b]8;;https://x\x1b\\link\x1b]8;;\x1b\\"), "link");
        assert_eq!(strip_ansi("\x1b[2 qhi\x1bM!"), "hi!");
        assert_eq!(strip_ansi("中文\x1b[31m红字\x1b[0m\x1b"), "中文红字\x1b");
        assert_eq!(strip_ansi("\x1b]unterminated"), "\x1b]unterminated");
        assert_eq!(strip_ansi("\x1b[31;12"), "\x1b[31;12");
    }

    #[test]
    fn test_ring_buffer_wrap_and_partial_line_drop() {
        let mut rb = RingBuffer::new(32);
        rb.push(b"line1-long-prefix\nline2\nline3\n");
        let (tail, trunc) = rb.read_tail(10);
        assert!(!trunc);
        assert_eq!(tail, "line1-long-prefix\nline2\nline3");

        // Push more so buffer wraps mid-line
        rb.push(b"line4\nline5\n");
        let (tail, trunc) = rb.read_tail(10);
        assert!(trunc);
        // Should not start with a partial "prefix" fragment; drops first partial line.
        assert_eq!(tail, "line2\nline3\nline4\nline5");

        let (last_one, _) = rb.read_tail(1);
        assert_eq!(last_one, "line5");

        let (clamped_zero, _) = rb.read_tail(0);
        assert_eq!(clamped_zero, "line5");
    }

    #[test]
    fn test_ring_buffer_single_oversized_line_keeps_content() {
        let mut rb = RingBuffer::new(10);
        rb.push(b"0123456789abcdef\n");
        let (tail, trunc) = rb.read_tail(10);
        assert!(trunc);
        assert_eq!(tail, "789abcdef");

        let mut rb2 = RingBuffer::new(10);
        rb2.push(b"01234\n6789abcdef\nend\n");
        let (tail2, trunc2) = rb2.read_tail(10);
        assert!(trunc2);
        assert_eq!(tail2, "end");
    }

    #[test]
    fn test_should_enable_color() {
        assert!(!should_enable_color(Some("1"), None, Some("1"), true));
        assert!(!should_enable_color(None, Some("dumb"), Some("1"), true));
        assert!(!should_enable_color(None, Some("DUMB"), None, true));
        assert!(should_enable_color(None, Some("xterm"), Some("1"), false));
        assert!(!should_enable_color(None, Some("xterm"), Some("0"), false));
        assert!(should_enable_color(Some(""), None, None, true));
        assert!(!should_enable_color(None, None, None, false));
    }

    #[test]
    fn test_logger_color_methods() {
        let l = Logger::with_color(true);
        assert_eq!(l.bold("a"), "\x1b[1ma\x1b[0m");
        assert_eq!(l.dim("a"), "\x1b[2ma\x1b[0m");
        assert_eq!(l.red("a"), "\x1b[31ma\x1b[0m");
        assert_eq!(l.bold_red("a"), "\x1b[1;31ma\x1b[0m");
        assert_eq!(l.green("a"), "\x1b[32ma\x1b[0m");
        assert_eq!(l.bold_green("a"), "\x1b[1;32ma\x1b[0m");
        assert_eq!(l.yellow("a"), "\x1b[33ma\x1b[0m");
        assert_eq!(l.cyan("a"), "\x1b[36ma\x1b[0m");
        assert_eq!(l.magenta("a"), "\x1b[35ma\x1b[0m");
        assert_eq!(l.bold(""), "");

        let off = Logger::disabled();
        assert_eq!(off.bold("a"), "a");
        let _ = Logger::stderr();
    }

    #[test]
    fn test_format_duration_brief_and_preview() {
        assert_eq!(format_duration_brief(Duration::from_millis(12)), "12ms");
        assert_eq!(format_duration_brief(Duration::from_millis(800)), "800ms");
        assert_eq!(format_duration_brief(Duration::from_millis(1000)), "1.0s");
        assert_eq!(format_duration_brief(Duration::from_millis(1500)), "1.5s");
        assert_eq!(format_duration_brief(Duration::from_secs(60)), "1m00.0s");
        assert_eq!(format_duration_brief(Duration::from_secs(127)), "2m07.0s");
        assert_eq!(short_preview("a   b\nc", 10), "a b c");
        assert_eq!(short_preview("abcdef", 3), "abc...");
    }
}
