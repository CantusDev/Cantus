use parking_lot::Mutex;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_LINE_BYTES: usize = 64 * 1024;
const MAX_LOGGED_MESSAGE_BYTES: usize = 8 * 1024;
const MAX_RAW_LOG_BYTES: u64 = 32 * 1024 * 1024;
const TAIL_LINES: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl PluginLevel {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Trace => "TRACE",
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Error => "ERROR",
        }
    }
}

#[derive(Debug, Default)]
pub struct LineNormalizer {
    last_level: Option<PluginLevel>,
}

impl LineNormalizer {
    pub fn normalize(&mut self, raw: &str) -> (PluginLevel, String) {
        let clean = strip_ansi(raw).trim_end_matches('\r').to_string();
        if clean.trim().is_empty() {
            return (self.last_level.unwrap_or(PluginLevel::Info), clean);
        }

        if let Some((level, message)) = parse_json_log(&clean) {
            self.last_level = Some(level);
            return (level, message);
        }
        if let Some(level) = parse_logfmt_level(&clean) {
            self.last_level = Some(level);
            return (level, clean);
        }
        if let Some((level, message)) = parse_prefixed(&clean) {
            self.last_level = Some(level);
            return (level, message);
        }
        if looks_like_panic(&clean) {
            self.last_level = Some(PluginLevel::Error);
            return (PluginLevel::Error, clean);
        }
        if looks_like_continuation(&clean) {
            let level = self.last_level.unwrap_or(PluginLevel::Error);
            return (level, clean);
        }
        (PluginLevel::Info, clean)
    }
}

fn parse_json_log(line: &str) -> Option<(PluginLevel, String)> {
    let value: Value = serde_json::from_str(line).ok()?;
    if !value.is_object() {
        return None;
    }
    let level = value
        .get("level")
        .and_then(Value::as_str)
        .and_then(parse_level_name)?;
    let message = value
        .get("message")
        .or_else(|| value.get("msg"))
        .and_then(Value::as_str)
        .unwrap_or(line)
        .to_string();
    Some((level, message))
}

fn parse_logfmt_level(line: &str) -> Option<PluginLevel> {
    for token in line.split_whitespace() {
        let lower = token.to_ascii_lowercase();
        if let Some(value) = lower.strip_prefix("level=") {
            return parse_level_name(value);
        }
    }
    None
}

fn parse_prefixed(line: &str) -> Option<(PluginLevel, String)> {
    let trimmed = line.trim_start();
    let stripped = trimmed.strip_prefix('[').unwrap_or(trimmed);
    let end = stripped
        .char_indices()
        .find(|(_, c)| !c.is_ascii_alphabetic())
        .map_or(stripped.len(), |(index, _)| index);
    if end == 0 {
        return None;
    }
    let word = &stripped[..end];
    let level = parse_level_name(word)?;
    let rest = stripped[end..]
        .trim_start_matches([']', ':', ' ', '\t'])
        .to_string();
    Some((level, rest))
}

fn parse_level_name(name: &str) -> Option<PluginLevel> {
    match name.to_ascii_lowercase().as_str() {
        "trace" | "verbose" => Some(PluginLevel::Trace),
        "debug" => Some(PluginLevel::Debug),
        "info" | "information" | "notice" => Some(PluginLevel::Info),
        "warn" | "warning" => Some(PluginLevel::Warn),
        "error" | "err" | "fatal" | "critical" | "panic" => Some(PluginLevel::Error),
        _ => None,
    }
}

fn looks_like_panic(line: &str) -> bool {
    line.contains("panicked at")
        || line.contains("Traceback (most recent call last)")
        || line.starts_with("panic:")
        || line.contains("FATAL ERROR")
}

fn looks_like_continuation(line: &str) -> bool {
    let trimmed = line.trim_start();
    line.starts_with(' ')
        || line.starts_with('\t')
        || trimmed.starts_with("at ")
        || trimmed.starts_with("File \"")
        || trimmed.starts_with("stack backtrace")
        || trimmed.starts_with("note:")
        || trimmed.starts_with("caused by")
        || trimmed.starts_with("Caused by")
}

fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars();
    while let Some(c) = chars.next() {
        if c != '\u{1b}' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('[') => {
                for c in chars.by_ref() {
                    if ('@'..='~').contains(&c) {
                        break;
                    }
                }
            }
            Some(']') => {
                for c in chars.by_ref() {
                    if c == '\u{7}' {
                        break;
                    }
                }
            }
            Some(other) => out.push(other),
            None => break,
        }
    }
    out
}

pub struct PluginLogSink {
    plugin: String,
    pid: u32,
    raw: Option<BufWriter<File>>,
    tail: Arc<Mutex<VecDeque<String>>>,
    normalizer: LineNormalizer,
}

impl PluginLogSink {
    pub fn new(plugin: &str, pid: u32, tail: Arc<Mutex<VecDeque<String>>>) -> Self {
        let raw = match open_raw_log(plugin) {
            Ok(file) => Some(BufWriter::new(file)),
            Err(error) => {
                tracing::warn!(
                    target: "cantus::plugin",
                    plugin = %plugin,
                    %error,
                    "failed to open raw plugin log file"
                );
                None
            }
        };
        Self {
            plugin: plugin.to_string(),
            pid,
            raw,
            tail,
            normalizer: LineNormalizer::default(),
        }
    }

    pub fn stderr_line(&mut self, line: &str) {
        let (level, message) = self.normalizer.normalize(line);
        self.record("stderr", level, &message);
    }

    pub fn stdout_line(&mut self, line: &str) {
        self.record("stdout", PluginLevel::Warn, line);
    }

    pub fn structured(&mut self, level: PluginLevel, message: &str) {
        self.record("log", level, message);
    }

    fn record(&mut self, stream: &str, level: PluginLevel, message: &str) {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        let message = bounded_message(message);
        if let Some(raw) = self.raw.as_mut() {
            let _ = writeln!(raw, "{stamp} [{stream}] [{}] {message}", level.as_str());
            let _ = raw.flush();
        }
        {
            let mut tail = self.tail.lock();
            if tail.len() == TAIL_LINES {
                tail.pop_front();
            }
            tail.push_back(format!("[{}] {message}", level.as_str()));
            drop(tail);
        }
        forward(&self.plugin, self.pid, level, message.as_ref());
    }
}

fn bounded_message(message: &str) -> Cow<'_, str> {
    if message.len() <= MAX_LOGGED_MESSAGE_BYTES {
        return Cow::Borrowed(message);
    }
    let mut end = MAX_LOGGED_MESSAGE_BYTES;
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    Cow::Owned(format!(
        "{} [truncated {} bytes]",
        &message[..end],
        message.len() - end
    ))
}

fn forward(plugin: &str, pid: u32, level: PluginLevel, message: &str) {
    match level {
        PluginLevel::Trace => {
            tracing::trace!(target: "cantus::plugin", plugin = %plugin, pid, "{message}");
        }
        PluginLevel::Debug => {
            tracing::debug!(target: "cantus::plugin", plugin = %plugin, pid, "{message}");
        }
        PluginLevel::Info => {
            tracing::info!(target: "cantus::plugin", plugin = %plugin, pid, "{message}");
        }
        PluginLevel::Warn => {
            tracing::warn!(target: "cantus::plugin", plugin = %plugin, pid, "{message}");
        }
        PluginLevel::Error => {
            tracing::error!(target: "cantus::plugin", plugin = %plugin, pid, "{message}");
        }
    }
}

#[must_use]
pub fn raw_log_path(plugin: &str) -> PathBuf {
    Path::new("logs")
        .join("plugins")
        .join(format!("{}.log", sanitize_name(plugin)))
}

fn open_raw_log(plugin: &str) -> std::io::Result<File> {
    let path = raw_log_path(plugin);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if std::fs::metadata(&path).is_ok_and(|meta| meta.len() > MAX_RAW_LOG_BYTES) {
        let _ = std::fs::rename(&path, path.with_extension("log.1"));
    }
    OpenOptions::new().create(true).append(true).open(path)
}

fn sanitize_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for c in name.chars() {
        if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
            out.push(c);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        "plugin".to_string()
    } else {
        out
    }
}

#[must_use]
pub const fn max_line_bytes() -> usize {
    MAX_LINE_BYTES
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_common_levels() {
        let mut norm = LineNormalizer::default();
        assert_eq!(norm.normalize("WARN something bad").0, PluginLevel::Warn);
        assert_eq!(norm.normalize("[ERROR] failed").0, PluginLevel::Error);
        assert_eq!(norm.normalize("INFO: ready").0, PluginLevel::Info);
        assert_eq!(norm.normalize("ERROR").0, PluginLevel::Error);
        assert_eq!(
            norm.normalize("{\"level\":\"debug\",\"message\":\"x\"}").0,
            PluginLevel::Debug
        );
        assert_eq!(norm.normalize("level=warning msg=x").0, PluginLevel::Warn);
    }

    #[test]
    fn panic_and_continuation_are_error() {
        let mut norm = LineNormalizer::default();
        assert_eq!(
            norm.normalize("thread 'main' panicked at src/x.rs:1").0,
            PluginLevel::Error
        );
        assert_eq!(norm.normalize("  2: core::panicking").0, PluginLevel::Error);
    }

    #[test]
    fn strips_ansi() {
        assert_eq!(strip_ansi("\u{1b}[31merror\u{1b}[0m"), "error");
    }

    #[test]
    fn sanitizes_plugin_names() {
        assert_eq!(sanitize_name("cantus-yt"), "cantus-yt");
        assert_eq!(sanitize_name("../evil name"), ".._evil_name");
    }

    #[test]
    fn bounds_logged_message_size() {
        let short = "ok";
        assert!(matches!(bounded_message(short), Cow::Borrowed(_)));

        let long = "é".repeat((MAX_LOGGED_MESSAGE_BYTES / 2) + 1);
        let bounded = bounded_message(&long);
        assert!(bounded.len() <= MAX_LOGGED_MESSAGE_BYTES + 64);
        assert!(bounded.is_char_boundary(bounded.len()));
        assert!(bounded.contains(" [truncated "));
        assert!(bounded.ends_with(" bytes]"));
    }
}
