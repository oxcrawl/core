use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::process::{Command, Output};

fn worker(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_oxcrawl-worker"));
    command.env_clear().args(args);
    command
}

fn assert_failure(output: Output, code: i32, expected: &str) {
    let diagnostic = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(code), "{diagnostic}");
    assert!(output.stdout.is_empty(), "{:?}", output.stdout);
    assert!(diagnostic.contains(expected), "{diagnostic}");
    assert!(!diagnostic.contains("panicked"), "{diagnostic}");
}

#[test]
fn malformed_policy_returns_a_usage_error() {
    let output = worker(&["serve"])
        .env("OXCRAWL_IO_POLICY", OsStr::from_bytes(b"strict\xff"))
        .output()
        .unwrap();
    assert_failure(output, 2, "OXCRAWL_IO_POLICY must be strict or migration");
}

#[test]
fn invalid_worker_roles_fail_with_actionable_diagnostics() {
    let output = worker(&["serve"]).output().unwrap();
    assert_failure(output, 1, "OXCRAWL_ROLE must be admit or fetch");

    let output = worker(&["serve"])
        .env("CRAWL4RS_ROLE", "fetch")
        .output()
        .unwrap();
    assert_failure(output, 1, "fetch workers require OXCRAWL_WORKER_ROLE");

    let output = worker(&["serve"])
        .env("OXCRAWL_ROLE", OsStr::from_bytes(b"fetch\xff"))
        .env("CRAWL4RS_ROLE", "fetch")
        .output()
        .unwrap();
    assert_failure(output, 1, "OXCRAWL_ROLE must be admit or fetch");
}

#[test]
fn browser_probe_requires_chromium_on_path() {
    let output = worker(&["probe-io"])
        .env("OXCRAWL_ROLE", "fetch")
        .env("OXCRAWL_WORKER_ROLE", "browser")
        .output()
        .unwrap();
    assert_failure(output, 1, "executable Chromium not found on PATH");
}

#[test]
fn malformed_partition_count_does_not_fall_back_to_legacy_settings() {
    let output = worker(&["serve"])
        .env("OXCRAWL_ROLE", "admit")
        .env("OXCRAWL_CLUSTER_REGION", "ap-northeast-1")
        .env("OXCRAWL_PARTITIONS", OsStr::from_bytes(b"256\xff"))
        .env("CRAWL4RS_PARTITIONS", "256")
        .output()
        .unwrap();
    assert_failure(
        output,
        1,
        "regional contract: invalid cluster partition count",
    );
}

#[test]
fn bad_standby_and_origin_settings_fail_before_services_start() {
    let output = worker(&["serve"])
        .env("OXCRAWL_ROLE", "admit")
        .env("OXCRAWL_ADMIT_STANDBY", "true")
        .output()
        .unwrap();
    assert_failure(output, 2, "OXCRAWL_ADMIT_STANDBY must be 0 or 1");

    let mut fetch = worker(&["serve"]);
    fetch.envs([
        ("OXCRAWL_ROLE", "fetch"),
        ("OXCRAWL_WORKER_ROLE", "http"),
        ("OXCRAWL_CLUSTER_REGION", "ap-northeast-1"),
        ("OXCRAWL_ORIGIN_RPS_MILLI", "500"),
    ]);
    let output = fetch.env("OXCRAWL_RPS", "NaN").output().unwrap();
    assert_failure(output, 1, "invalid regional origin allocation");

    let output = fetch
        .env_remove("OXCRAWL_RPS")
        .env("OXCRAWL_ORIGIN_BURST", "3")
        .output()
        .unwrap();
    assert_failure(output, 1, "regional fetch requires shared origin admission");
}
