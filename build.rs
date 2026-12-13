use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=.git/HEAD");

    let build_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    println!("cargo:rustc-env=CANTUS_BUILD_TIME_MS={build_ms}");

    if let Some(branch) = git(&["rev-parse", "--abbrev-ref", "HEAD"]) {
        println!("cargo:rustc-env=CANTUS_GIT_BRANCH={branch}");
    }
    if let Some(commit) = git(&["rev-parse", "--short", "HEAD"]) {
        println!("cargo:rustc-env=CANTUS_GIT_COMMIT={commit}");
    }
    if let Some(seconds) = git(&["log", "-1", "--format=%ct"])
        && let Ok(secs) = seconds.parse::<u128>()
    {
        println!("cargo:rustc-env=CANTUS_GIT_COMMIT_TIME_MS={}", secs * 1000);
    }
}
