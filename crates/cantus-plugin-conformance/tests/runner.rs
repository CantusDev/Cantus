use cantus_plugin_conformance::{CheckStatus, run};
use std::path::PathBuf;
use std::time::Duration;

fn python_available() -> bool {
    std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|output| output.status.success())
}

fn fixture(name: &str) -> Vec<String> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join(name);
    vec!["python3".to_string(), path.to_string_lossy().to_string()]
}

#[tokio::test]
async fn reference_plugin_passes() {
    if !python_available() {
        return;
    }
    let report = run(&fixture("reference_plugin.py"), Duration::from_secs(5)).await;
    report.print_human();
    assert!(!report.failed(), "unexpected failures: {report:?}");
    assert!(
        report
            .checks
            .iter()
            .any(|check| check.name == "concurrency" && check.status == CheckStatus::Pass)
    );
    assert!(
        report.checks.iter().any(|check| {
            check.name == "log_notifications" && check.status == CheckStatus::Pass
        })
    );
    assert!(report.checks.iter().any(|check| {
        check.name == "handshake.limits.max_inflight" && check.status == CheckStatus::Pass
    }));
    assert!(
        report
            .checks
            .iter()
            .any(|check| { check.name == "handle_http" && check.status == CheckStatus::Pass })
    );
    assert!(
        report
            .checks
            .iter()
            .any(|check| { check.name == "handshake.routes" && check.status == CheckStatus::Pass })
    );
    assert!(
        report.checks.iter().any(|check| {
            check.name == "handle_http_stream" && check.status == CheckStatus::Pass
        })
    );
}

#[tokio::test]
async fn declared_streaming_route_requires_handler() {
    if !python_available() {
        return;
    }
    let report = run(&fixture("missing_stream_plugin.py"), Duration::from_secs(5)).await;
    report.print_human();
    assert!(report.failed());
    assert!(report.checks.iter().any(|check| {
        check.name == "handle_http_stream"
            && check.status == CheckStatus::Fail
            && check.detail.contains("declared streaming route")
    }));
}

#[tokio::test]
async fn host_call_notifications_are_answered() {
    if !python_available() {
        return;
    }
    let report = run(&fixture("host_call_plugin.py"), Duration::from_secs(5)).await;
    report.print_human();
    assert!(!report.failed(), "unexpected failures: {report:?}");
    assert!(
        report
            .checks
            .iter()
            .any(|check| check.name == "handle_http" && check.status == CheckStatus::Pass)
    );
    assert!(
        report
            .checks
            .iter()
            .any(|check| { check.name == "response_ids" && check.status == CheckStatus::Pass })
    );
}

#[tokio::test]
async fn plugin_without_protocol_is_rejected() {
    if !python_available() {
        return;
    }
    let report = run(&fixture("no_protocol_plugin.py"), Duration::from_secs(5)).await;
    report.print_human();
    assert!(report.failed());
    assert!(
        report.checks.iter().any(|check| {
            check.name == "handshake.protocol" && check.status == CheckStatus::Fail
        })
    );
}

#[tokio::test]
async fn mirror_descriptor_is_accepted() {
    if !python_available() {
        return;
    }
    let report = run(&fixture("mirror_plugin.py"), Duration::from_secs(5)).await;
    report.print_human();
    assert!(!report.failed(), "unexpected failures: {report:?}");
    assert!(report.checks.iter().any(|check| {
        check.name == "open_stream"
            && check.status == CheckStatus::Pass
            && check.detail.contains("mirror")
    }));
}

#[tokio::test]
async fn broken_plugin_is_reported() {
    if !python_available() {
        return;
    }
    let report = run(&fixture("broken_plugin.py"), Duration::from_secs(5)).await;
    report.print_human();
    assert!(report.failed());
    assert!(
        report
            .checks
            .iter()
            .any(|check| check.name == "stdout" && check.status == CheckStatus::Fail)
    );
    assert!(
        report
            .checks
            .iter()
            .any(|check| check.name == "response_ids" && check.status == CheckStatus::Fail)
    );
    assert!(
        report
            .checks
            .iter()
            .any(|check| check.name == "unknown_method" && check.status == CheckStatus::Fail)
    );
}

#[tokio::test]
async fn duplicate_response_ids_are_reported() {
    if !python_available() {
        return;
    }
    let report = run(&fixture("duplicate_id_plugin.py"), Duration::from_secs(3)).await;
    report.print_human();
    assert!(report.failed());
    assert!(report.checks.iter().any(|check| {
        check.name == "response_ids"
            && check.status == CheckStatus::Fail
            && check.detail.contains("unknown id")
    }));
}

#[tokio::test]
async fn empty_mirror_list_is_rejected() {
    if !python_available() {
        return;
    }
    let report = run(&fixture("empty_mirror_plugin.py"), Duration::from_secs(3)).await;
    report.print_human();
    assert!(report.failed());
    assert!(
        report
            .checks
            .iter()
            .any(|check| { check.name == "open_stream" && check.status == CheckStatus::Fail })
    );
}

#[tokio::test]
async fn hanging_plugin_times_out_but_stays_alive() {
    if !python_available() {
        return;
    }
    let report = run(&fixture("hang_plugin.py"), Duration::from_secs(1)).await;
    report.print_human();
    assert!(report.failed());
    assert!(
        report
            .checks
            .iter()
            .any(|check| { check.name == "ping" && check.status == CheckStatus::Fail })
    );
    assert!(
        report
            .checks
            .iter()
            .any(|check| check.name == "process" && check.status == CheckStatus::Pass)
    );
}

#[tokio::test]
async fn crashing_plugin_is_reported() {
    if !python_available() {
        return;
    }
    let report = run(&fixture("crash_plugin.py"), Duration::from_secs(3)).await;
    report.print_human();
    assert!(report.failed());
    assert!(
        report
            .checks
            .iter()
            .any(|check| check.name == "process" && check.status == CheckStatus::Fail)
    );
    assert!(
        report
            .checks
            .iter()
            .any(|check| { check.name == "ping" && check.status == CheckStatus::Fail })
    );
}
