#[cfg(target_os = "linux")]
use parking_lot::Mutex;
#[cfg(target_os = "linux")]
use std::collections::HashSet;
#[cfg(target_os = "linux")]
use std::fs;
#[cfg(target_os = "linux")]
use std::io::{self, Read};
#[cfg(target_os = "linux")]
use std::path::Path;
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(target_os = "linux")]
use std::time::{Duration, Instant};
#[cfg(target_os = "linux")]
use tracing::{debug, info, warn};

#[cfg(target_os = "linux")]
const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
#[cfg(target_os = "linux")]
const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);
#[cfg(target_os = "linux")]
const REPORT_INTERVAL: Duration = Duration::from_secs(30);
#[cfg(target_os = "linux")]
const SUMMARY_INTERVAL: Duration = Duration::from_secs(60);
#[cfg(target_os = "linux")]
const PROCESS_SPIKE_PERCENT: f64 = 80.0;
#[cfg(target_os = "linux")]
const THREAD_SPIKE_PERCENT: f64 = 50.0;
#[cfg(target_os = "linux")]
const RUNTIME_LAG_WARN_MS: u64 = 500;
#[cfg(target_os = "linux")]
const MAX_REPORTED_THREADS: usize = 8;
#[cfg(target_os = "linux")]
const MAX_TRACKED_PROCESSES: usize = 32;
#[cfg(target_os = "linux")]
const MAX_PROCESS_TREE_DEPTH: usize = 4;

#[cfg(target_os = "linux")]
static LAST_HEARTBEAT: Mutex<Option<Instant>> = Mutex::new(None);
#[cfg(target_os = "linux")]
static MAX_RUNTIME_LAG_MS: AtomicU64 = AtomicU64::new(0);

#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
struct ThreadSample {
    tid: u32,
    name: String,
    cpu_jiffies: u64,
    sampled_at: Instant,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
struct ThreadUsage {
    name: String,
    tid: u32,
    cpu_percent: f64,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
struct ProcessSample {
    pid: u32,
    name: String,
    cpu_jiffies: u64,
    sampled_at: Instant,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
struct ProcessUsage {
    name: String,
    pid: u32,
    cpu_percent: f64,
}

pub fn start() {
    #[cfg(target_os = "linux")]
    start_linux();
    #[cfg(not(target_os = "linux"))]
    tracing::debug!("CPU watchdog thread sampling is only available on Linux");
}

#[cfg(target_os = "linux")]
fn start_linux() {
    let started = Instant::now();
    *LAST_HEARTBEAT.lock() = Some(started);
    MAX_RUNTIME_LAG_MS.store(0, Ordering::Relaxed);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(HEARTBEAT_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last = None;
        loop {
            tick.tick().await;
            let now = Instant::now();
            if let Some(previous) = last {
                let lag = runtime_lag_ms(now.duration_since(previous));
                MAX_RUNTIME_LAG_MS.fetch_max(lag, Ordering::Relaxed);
            }
            last = Some(now);
            *LAST_HEARTBEAT.lock() = Some(now);
        }
    });
    match std::thread::Builder::new()
        .name("cantus-watchdog".into())
        .spawn(run_linux)
    {
        Ok(_) => info!(
            interval = ?SAMPLE_INTERVAL,
            process_spike_percent = PROCESS_SPIKE_PERCENT,
            thread_spike_percent = THREAD_SPIKE_PERCENT,
            runtime_lag_warn_ms = RUNTIME_LAG_WARN_MS,
            "CPU watchdog started"
        ),
        Err(error) => warn!(%error, "failed to start CPU watchdog thread"),
    }
}

#[cfg(target_os = "linux")]
fn elapsed_ms(started: Instant, finished: Instant) -> u64 {
    u64::try_from(finished.saturating_duration_since(started).as_millis()).unwrap_or(u64::MAX)
}

#[cfg(target_os = "linux")]
fn process_cpu_percent(
    previous: Option<&ThreadSample>,
    current: Option<&ThreadSample>,
    tick_hz: f64,
) -> f64 {
    let (Some(previous), Some(current)) = (previous, current) else {
        return 0.0;
    };
    let elapsed = current
        .sampled_at
        .saturating_duration_since(previous.sampled_at)
        .as_secs_f64()
        .max(0.001);
    percent(
        current.cpu_jiffies.saturating_sub(previous.cpu_jiffies),
        tick_hz,
        elapsed,
    )
}

#[cfg(target_os = "linux")]
struct SampleMetrics<'a> {
    process_percent: f64,
    children_percent: f64,
    unlisted_percent: f64,
    hottest_percent: f64,
    runtime_lag_ms: u64,
    sample_ms: u64,
    thread_count: usize,
    usage: &'a [ThreadUsage],
    child_usage: &'a [ProcessUsage],
}

#[cfg(target_os = "linux")]
impl SampleMetrics<'_> {
    fn log_summary(&self) {
        let threads = format_thread_usage(self.usage);
        let children = format_process_usage(self.child_usage);
        debug!(
            process_cpu_percent = self.process_percent,
            children_cpu_percent = self.children_percent,
            unlisted_cpu_percent = self.unlisted_percent,
            hottest_thread_percent = self.hottest_percent,
            runtime_lag_ms = self.runtime_lag_ms,
            sample_ms = self.sample_ms,
            thread_count = self.thread_count,
            threads = %threads,
            children = %children,
            "CPU usage sample"
        );
    }

    fn log_spike(&self, spike_ms: u64, cpu_spike: bool) {
        let threads = format_thread_usage(self.usage);
        let children = format_process_usage(self.child_usage);
        if cpu_spike {
            warn!(
                process_cpu_percent = self.process_percent,
                children_cpu_percent = self.children_percent,
                unlisted_cpu_percent = self.unlisted_percent,
                hottest_thread_percent = self.hottest_percent,
                spike_ms,
                runtime_lag_ms = self.runtime_lag_ms,
                sample_ms = self.sample_ms,
                threads = %threads,
                children = %children,
                "CPU spike detected"
            );
        } else {
            warn!(
                process_cpu_percent = self.process_percent,
                children_cpu_percent = self.children_percent,
                unlisted_cpu_percent = self.unlisted_percent,
                hottest_thread_percent = self.hottest_percent,
                spike_ms,
                runtime_lag_ms = self.runtime_lag_ms,
                sample_ms = self.sample_ms,
                threads = %threads,
                children = %children,
                "Runtime lag detected"
            );
        }
    }
}

#[cfg(target_os = "linux")]
fn run_linux() {
    let tick_hz = proc_tick_hz().max(1.0);
    let mut buf = String::new();
    let mut previous = read_threads(&mut buf).unwrap_or_default();
    let mut previous_children = read_children(&mut buf);
    let mut previous_process = read_process_sample(&mut buf);
    let mut warned_unreadable = false;
    let mut spike_started: Option<Instant> = None;
    let mut last_report: Option<Instant> = None;
    let mut last_summary: Option<Instant> = None;

    loop {
        std::thread::sleep(SAMPLE_INTERVAL);
        let scan_started = Instant::now();

        let current = match read_threads(&mut buf) {
            Ok(threads) => threads,
            Err(error) => {
                if !warned_unreadable {
                    warn!(%error, "CPU watchdog cannot read /proc/self/task");
                    warned_unreadable = true;
                }
                previous.clear();
                previous_children = read_children(&mut buf);
                previous_process = read_process_sample(&mut buf).or(previous_process);
                continue;
            }
        };
        warned_unreadable = false;
        let current_children = read_children(&mut buf);
        let current_process = read_process_sample(&mut buf);
        let sample_finished = Instant::now();
        let sample_ms = elapsed_ms(scan_started, sample_finished);
        let process_percent =
            process_cpu_percent(previous_process.as_ref(), current_process.as_ref(), tick_hz);
        let usage = thread_usage(&previous, &current, tick_hz);
        let child_usage = process_usage(&previous_children, &current_children, tick_hz);
        let children_percent: f64 = child_usage.iter().map(|child| child.cpu_percent).sum();
        let listed_percent: f64 = usage.iter().map(|thread| thread.cpu_percent).sum();
        // Process jiffies include CPU from threads that already exited and the
        // first interval of newly created threads, which the live thread scan
        // cannot attribute. Keep the remainder visible instead of silently
        // making the per-thread list disagree with the process total.
        let unlisted_percent = (process_percent - listed_percent).max(0.0);
        let tree_percent = process_percent + children_percent;
        let hottest = usage.first().map_or(0.0, |thread| thread.cpu_percent);
        let lag_ms = heartbeat_lag_ms();
        let sample_at = current_process
            .as_ref()
            .map_or(sample_finished, |sample| sample.sampled_at);
        let metrics = SampleMetrics {
            process_percent,
            children_percent,
            unlisted_percent,
            hottest_percent: hottest,
            runtime_lag_ms: lag_ms,
            sample_ms,
            thread_count: current.len(),
            usage: &usage,
            child_usage: &child_usage,
        };
        if last_summary
            .is_none_or(|reported| sample_at.duration_since(reported) >= SUMMARY_INTERVAL)
        {
            last_summary = Some(sample_at);
            metrics.log_summary();
        }
        let cpu_spike = tree_percent >= PROCESS_SPIKE_PERCENT || hottest >= THREAD_SPIKE_PERCENT;
        let lag_spike = lag_ms >= RUNTIME_LAG_WARN_MS;
        if cpu_spike || lag_spike {
            let started = *spike_started.get_or_insert(sample_at);
            let should_report = last_report
                .is_none_or(|reported| sample_at.duration_since(reported) >= REPORT_INTERVAL);
            if should_report {
                last_report = Some(sample_at);
                let spike_ms = elapsed_ms(started, sample_at);
                metrics.log_spike(spike_ms, cpu_spike);
            }
        } else {
            if let Some(started) = spike_started.take() {
                let duration_ms = elapsed_ms(started, sample_at);
                info!(duration_ms, "CPU spike ended");
            }
            last_report = None;
        }

        previous = current;
        previous_children = current_children;
        if current_process.is_some() {
            previous_process = current_process;
        }
    }
}

#[cfg(target_os = "linux")]
fn thread_usage(
    previous: &[ThreadSample],
    current: &[ThreadSample],
    tick_hz: f64,
) -> Vec<ThreadUsage> {
    let mut usage = Vec::new();
    for sample in current {
        let Some(old) = previous.iter().find(|old| old.tid == sample.tid) else {
            // A thread created during this interval is skipped so its entire
            // lifetime CPU is not charged to one second.
            continue;
        };
        let delta = sample.cpu_jiffies.saturating_sub(old.cpu_jiffies);
        if delta == 0 {
            continue;
        }
        let elapsed = sample
            .sampled_at
            .saturating_duration_since(old.sampled_at)
            .as_secs_f64()
            .max(0.001);
        let cpu_percent = percent(delta, tick_hz, elapsed);
        if cpu_percent >= 0.1 {
            usage.push(ThreadUsage {
                name: sample.name.clone(),
                tid: sample.tid,
                cpu_percent,
            });
        }
    }
    usage.sort_by(|left, right| right.cpu_percent.total_cmp(&left.cpu_percent));
    usage
}

#[cfg(target_os = "linux")]
fn process_usage(
    previous: &[ProcessSample],
    current: &[ProcessSample],
    tick_hz: f64,
) -> Vec<ProcessUsage> {
    let mut usage = Vec::new();
    for sample in current {
        let Some(old) = previous.iter().find(|old| old.pid == sample.pid) else {
            continue;
        };
        let delta = sample.cpu_jiffies.saturating_sub(old.cpu_jiffies);
        if delta == 0 {
            continue;
        }
        let elapsed = sample
            .sampled_at
            .saturating_duration_since(old.sampled_at)
            .as_secs_f64()
            .max(0.001);
        let cpu_percent = percent(delta, tick_hz, elapsed);
        if cpu_percent >= 0.1 {
            usage.push(ProcessUsage {
                name: sample.name.clone(),
                pid: sample.pid,
                cpu_percent,
            });
        }
    }
    usage.sort_by(|left, right| right.cpu_percent.total_cmp(&left.cpu_percent));
    usage
}

#[cfg(target_os = "linux")]
fn percent(delta_jiffies: u64, tick_hz: f64, elapsed_secs: f64) -> f64 {
    let bounded = u32::try_from(delta_jiffies.min(u64::from(u32::MAX))).unwrap_or(u32::MAX);
    f64::from(bounded) / tick_hz / elapsed_secs * 100.0
}

#[cfg(target_os = "linux")]
fn format_thread_usage(usage: &[ThreadUsage]) -> String {
    usage
        .iter()
        .take(MAX_REPORTED_THREADS)
        .map(|thread| format!("{}#{}={:.1}%", thread.name, thread.tid, thread.cpu_percent))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(target_os = "linux")]
fn format_process_usage(usage: &[ProcessUsage]) -> String {
    usage
        .iter()
        .take(MAX_REPORTED_THREADS)
        .map(|process| {
            format!(
                "{}#{}={:.1}%",
                process.name, process.pid, process.cpu_percent
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(target_os = "linux")]
fn runtime_lag_ms(gap: Duration) -> u64 {
    u64::try_from(gap.saturating_sub(HEARTBEAT_INTERVAL).as_millis()).unwrap_or(u64::MAX)
}

#[cfg(target_os = "linux")]
fn heartbeat_lag_ms() -> u64 {
    let recorded = MAX_RUNTIME_LAG_MS.swap(0, Ordering::Relaxed);
    let current = LAST_HEARTBEAT
        .lock()
        .as_ref()
        .map_or(0, |at| runtime_lag_ms(at.elapsed()));
    recorded.max(current)
}

#[cfg(target_os = "linux")]
fn read_file(path: impl AsRef<Path>, buf: &mut String) -> io::Result<()> {
    buf.clear();
    fs::File::open(path)?.read_to_string(buf)?;
    Ok(())
}

#[cfg(target_os = "linux")]
fn read_threads(buf: &mut String) -> io::Result<Vec<ThreadSample>> {
    let mut threads = Vec::new();
    for entry in fs::read_dir("/proc/self/task")? {
        let entry = entry?;
        let Some(tid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if read_file(entry.path().join("stat"), buf).is_err() {
            continue;
        }
        if let Some(sample) = parse_thread_stat(buf, tid) {
            threads.push(sample);
        }
    }
    if threads.is_empty() {
        return Err(io::Error::other("no readable /proc/self/task entries"));
    }
    Ok(threads)
}

#[cfg(target_os = "linux")]
fn read_children(buf: &mut String) -> Vec<ProcessSample> {
    let mut children = Vec::new();
    let mut seen = HashSet::new();
    let mut pending = vec![(std::process::id(), 0_usize)];
    while let Some((parent, depth)) = pending.pop() {
        if depth >= MAX_PROCESS_TREE_DEPTH {
            continue;
        }
        let Ok(tasks) = fs::read_dir(format!("/proc/{parent}/task")) else {
            continue;
        };
        for task in tasks.flatten() {
            if read_file(task.path().join("children"), buf).is_err() {
                continue;
            }
            let pids: Vec<u32> = buf
                .split_whitespace()
                .filter_map(|value| value.parse::<u32>().ok())
                .collect();
            for pid in pids {
                if pid == 0 || !seen.insert(pid) {
                    continue;
                }
                if read_file(format!("/proc/{pid}/stat"), buf).is_err() {
                    continue;
                }
                let Some(sample) = parse_thread_stat(buf, pid) else {
                    continue;
                };
                children.push(ProcessSample {
                    pid,
                    name: sample.name,
                    cpu_jiffies: sample.cpu_jiffies,
                    sampled_at: sample.sampled_at,
                });
                if children.len() >= MAX_TRACKED_PROCESSES {
                    return children;
                }
                pending.push((pid, depth + 1));
            }
        }
    }
    children
}

#[cfg(target_os = "linux")]
fn read_process_sample(buf: &mut String) -> Option<ThreadSample> {
    read_file("/proc/self/stat", buf).ok()?;
    parse_thread_stat(buf, 0)
}

#[cfg(target_os = "linux")]
fn parse_thread_stat(stat: &str, tid: u32) -> Option<ThreadSample> {
    let open = stat.find('(')?;
    let close = stat.rfind(')')?;
    let name = stat.get(open + 1..close)?.trim().to_string();
    let parts: Vec<&str> = stat.get(close + 1..)?.split_whitespace().collect();
    let utime = parts.get(11)?.parse::<u64>().ok()?;
    let stime = parts.get(12)?.parse::<u64>().ok()?;
    Some(ThreadSample {
        tid,
        name,
        cpu_jiffies: utime.saturating_add(stime),
        sampled_at: Instant::now(),
    })
}

#[cfg(target_os = "linux")]
fn proc_tick_hz() -> f64 {
    unsafe extern "C" {
        fn sysconf(name: i32) -> i64;
    }
    const SC_CLK_TCK: i32 = 2;
    let value = unsafe { sysconf(SC_CLK_TCK) };
    if value > 0 {
        f64::from(i32::try_from(value).unwrap_or(100))
    } else {
        100.0
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn parses_thread_stat_with_parentheses_in_name() {
        let sample = parse_thread_stat(
            "1234 (my (weird) worker) R 0 0 0 0 0 0 0 0 0 0 7 5 0 0 20 0 1",
            1234,
        )
        .unwrap();
        assert_eq!(sample.tid, 1234);
        assert_eq!(sample.name, "my (weird) worker");
        assert_eq!(sample.cpu_jiffies, 12);
    }

    #[test]
    fn computes_cpu_percent_from_jiffies() {
        assert!((percent(100, 100.0, 1.0) - 100.0).abs() < 1e-9);
        assert!((percent(200, 100.0, 1.0) - 200.0).abs() < 1e-9);
    }

    #[test]
    fn heartbeat_gap_beyond_interval_is_runtime_lag() {
        assert_eq!(runtime_lag_ms(Duration::from_millis(99)), 0);
        assert_eq!(runtime_lag_ms(Duration::from_millis(100)), 0);
        assert_eq!(runtime_lag_ms(Duration::from_millis(101)), 1);
        assert_eq!(runtime_lag_ms(Duration::from_millis(250)), 150);
    }
}
