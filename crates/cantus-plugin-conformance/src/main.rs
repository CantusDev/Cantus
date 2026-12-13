use cantus_plugin_conformance::{DEFAULT_TIMEOUT, run};
use std::process::ExitCode;
use std::time::Duration;

const USAGE: &str = "usage: cantus-plugin-conformance [--json] [--timeout-secs N] -- <command...>";

fn usage() -> ! {
    eprintln!("{USAGE}");
    std::process::exit(2);
}

fn help() -> ! {
    println!("{USAGE}");
    println!();
    println!("Runs the Cantus plugin protocol conformance suite against an IPC plugin command.");
    println!("  --json           print a machine-readable report");
    println!("  --timeout-secs   per-call timeout in seconds (default 10)");
    std::process::exit(0);
}

fn parse_timeout(value: Option<String>) -> Duration {
    value
        .and_then(|value| value.parse::<u64>().ok())
        .map_or(DEFAULT_TIMEOUT, Duration::from_secs)
}

#[tokio::main]
async fn main() -> ExitCode {
    let mut json = false;
    let mut timeout = DEFAULT_TIMEOUT;
    let mut command = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => help(),
            "--json" => json = true,
            "--timeout-secs" => timeout = parse_timeout(args.next()),
            "--" => {
                command.extend(args);
                break;
            }
            other => {
                command.push(other.to_string());
                command.extend(args);
                break;
            }
        }
    }
    if command.is_empty() {
        usage();
    }
    let report = run(&command, timeout).await;
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report.to_json()).unwrap_or_else(|_| "{}".to_string())
        );
    } else {
        report.print_human();
    }
    if report.failed() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
