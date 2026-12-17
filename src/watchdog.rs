#[cfg(target_os = "linux")]
use parking_lot::Mutex;
#[cfg(target_os = "linux")]
use std::fs;
#[cfg(target_os = "linux")]
use std::io;
#[cfg(target_os = "linux")]
use std::time::{Duration, Instant};
#[cfg(target_os = "linux")]
use tracing::{info, warn};

#[cfg(target_os = "linux")]
const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
#[cfg(target_os = "linux")]
const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);
#[cfg(target_os = "linux")]
const REPORT_INTERVAL: Duration = Duration::from_secs(5);
#[cfg(target_os = "linux")]
const PROCESS_SPIKE_PERCENT: f64 = 50.0;
#[cfg(target_os = "linux")]
const THREAD_SPIKE_PERCENT: f64 = 25.0;
#[cfg(target_os = "linux")]
const RUNTIME_LAG_WARN_MS: u64 = 500;
#[cfg(target_os = "linux")]
const MAX_REPORTED_THREADS: usize = 8;

#[cfg(target_os = "linux")]
static LAST_HEARTBEAT: Mutex<Option<Instant>> = Mutex::new(None);

#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
struct ThreadSample {
    tid: u32,
    name: String,
    cpu_jiffies: u64,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
struct ThreadUsage {
    name: String,
    tid: u32,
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
    *LAST_HEARTBEAT.lock() = Some(Instant::now());
    tokio::spawn(async {
        let mut tick = tokio::time::interval(HEARTBEAT_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            *LAST_HEARTBEAT.lock() = Some(Instant::now());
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
fn run_linux() {
    let tick_hz = proc_tick_hz().max(1.0);
    let mut previous_at = Instant::now();
    let mut previous = read_threads().unwrap_or_default();
    let mut previous_process_jiffies = read_process_jiffies().unwrap_or(0);
    let mut warned_unreadable = false;
    let mut spike_started: Option<Instant> = None;
    let mut last_report: Option<Instant> = None;

    loop {
        std::thread::sleep(SAMPLE_INTERVAL);
        let now = Instant::now();
        let elapsed = now.duration_since(previous_at).as_secs_f64().max(0.001);

        let current = match read_threads() {
            Ok(threads) => threads,
            Err(error) => {
                if !warned_unreadable {
                    warn!(%error, "CPU watchdog cannot read /proc/self/task");
                    warned_unreadable = true;
                }
                previous_at = now;
                continue;
            }
        };

        let current_process_jiffies = read_process_jiffies()
            .unwrap_or_else(|| current.iter().map(|sample| sample.cpu_jiffies).sum());
        let process_percent = percent(
            current_process_jiffies.saturating_sub(previous_process_jiffies),
            tick_hz,
            elapsed,
        );
        let mut usage: Vec<ThreadUsage> = Vec::new();
        for sample in &current {
            let previous_jiffies = previous
                .iter()
                .find(|old| old.tid == sample.tid)
                .map_or(sample.cpu_jiffies, |old| old.cpu_jiffies);
            let delta = sample.cpu_jiffies.saturating_sub(previous_jiffies);
            if delta == 0 {
                continue;
            }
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
        let hottest = usage.first().map_or(0.0, |thread| thread.cpu_percent);
        let lag_ms = heartbeat_lag_ms();
        let spike = process_percent >= PROCESS_SPIKE_PERCENT
            || hottest >= THREAD_SPIKE_PERCENT
            || lag_ms >= RUNTIME_LAG_WARN_MS;

        if spike {
            let started = *spike_started.get_or_insert(now);
            let should_report =
                last_report.is_none_or(|reported| now.duration_since(reported) >= REPORT_INTERVAL);
            if should_report {
                last_report = Some(now);
                let threads = format_thread_usage(&usage);
                warn!(
                    process_cpu_percent = process_percent,
                    hottest_thread_percent = hottest,
                    spike_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    runtime_lag_ms = lag_ms,
                    threads = %threads,
                    "CPU spike detected"
                );
            }
        } else {
            if let Some(started) = spike_started.take() {
                info!(
                    duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "CPU spike ended"
                );
            }
            last_report = None;
        }

        previous = current;
        previous_at = now;
        previous_process_jiffies = current_process_jiffies;
    }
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
fn heartbeat_lag_ms() -> u64 {
    let last = *LAST_HEARTBEAT.lock();
    last.map_or(0, |at| {
        u64::try_from(at.elapsed().as_millis()).unwrap_or(u64::MAX)
    })
}

#[cfg(target_os = "linux")]
fn read_threads() -> io::Result<Vec<ThreadSample>> {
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
        let Ok(stat) = fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        if let Some(sample) = parse_thread_stat(&stat, tid) {
            threads.push(sample);
        }
    }
    if threads.is_empty() {
        return Err(io::Error::other("no readable /proc/self/task entries"));
    }
    Ok(threads)
}

#[cfg(target_os = "linux")]
fn read_process_jiffies() -> Option<u64> {
    let stat = fs::read_to_string("/proc/self/stat").ok()?;
    parse_thread_stat(&stat, 0).map(|sample| sample.cpu_jiffies)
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
}
