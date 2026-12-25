use std::{
    fs,
    io::{BufRead as _, BufReader},
    process::{Command, Stdio},
    time::{SystemTime, UNIX_EPOCH},
};

use paykit_server::config::DATABASE_RESTORED_AT;
use serde_json::Value;

const KEY: &str = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
const MASTER_KEY: &str = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";
const DATABASE_URL: &str = "postgres://paykit:deployment-check-secret@127.0.0.1:1/paykit";

fn config(client_id: bool) -> String {
    format!(
        r#"[http]
listen_addr = "127.0.0.1:3001"
[signed_services]
trusted_public_keys = ["{KEY}"]
[setup]
allowed_origins = ["http://127.0.0.1:8080"]
[paykit]
{}app_id = "paykit-server"
network = "mainnet"
[bitcoin]
network = "regtest"
[electrum]
endpoint = "tcp://127.0.0.1:50001"
[outbox]
poll_interval = "5s"
"#,
        if client_id {
            "client_id = \"app.paykit.server\"\n"
        } else {
            ""
        }
    )
}

fn run_check(source: &str, extra_args: &[&str]) -> std::process::Output {
    run_check_in(&[], source, extra_args)
}

/// Runs the check with more environment variables.
fn run_check_in(
    environment: &[(&str, &str)],
    source: &str,
    extra_args: &[&str],
) -> std::process::Output {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("paykit-check-config-{nonce}.toml"));
    fs::write(&path, source).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_paykit-server"))
        .arg("--check-config")
        .args(extra_args)
        .env("PAYKIT_CONFIG", &path)
        .env("PAYKIT_DATABASE_URL", DATABASE_URL)
        .env("PAYKIT_MASTER_KEY", MASTER_KEY)
        .envs(environment.iter().copied())
        .output()
        .unwrap();
    fs::remove_file(path).unwrap();
    output
}

#[test]
fn check_config_validates_without_connecting_to_postgres() {
    let output = run_check(&config(true), &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        "configuration valid"
    );
}

#[test]
fn checked_in_example_config_is_valid() {
    let source = include_str!("../../config/paykit-server.example.toml").replace(
        "# trusted_public_keys = [\"pubky<locks-key>\", \"pubky<marketplace-key>\"]",
        &format!("trusted_public_keys = [\"{KEY}\"]"),
    );
    let output = run_check(&source, &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn check_config_reports_missing_client_id_without_secrets() {
    let output = run_check(&config(false), &[]);
    assert!(!output.status.success());
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(combined.contains("paykit.client_id"), "{combined}");
    assert!(!combined.contains(MASTER_KEY));
    assert!(!combined.contains(DATABASE_URL));
    assert!(!combined.contains("deployment-check-secret"));
}

#[test]
fn the_database_was_put_back_at_a_time_in_the_past() {
    let run = |at| run_check_in(&[(DATABASE_RESTORED_AT, at)], &config(true), &[]);
    for at in ["2026-11-30T18:00:00Z", "2026-11-30T18:00:00.5+01:00"] {
        assert!(run(at).status.success(), "{at}");
    }
    for at in [
        "",
        "1",
        "2026-12-23",
        "2026-12-23T18:00:00",
        "9999-01-01T00:00:00Z",
    ] {
        let refused = run(at);
        assert!(!refused.status.success(), "{at}");
        let error = String::from_utf8_lossy(&refused.stderr).into_owned();
        assert!(error.contains(DATABASE_RESTORED_AT), "{error}");
    }
}

#[test]
fn unknown_arguments_fail_closed() {
    let output = run_check(&config(true), &["--unexpected"]);
    assert!(!output.status.success());
}

#[test]
fn check_config_rejects_runtime_invalid_bind_and_electrum_values() {
    for (source, expected) in [
        (
            config(true).replace("127.0.0.1:3001", "not-a-socket-address"),
            "http.listen_addr",
        ),
        (
            config(true).replace(
                "listen_addr = \"127.0.0.1:3001\"",
                "listen_addr = \"127.0.0.1:3001\"\ntrusted_proxy_hops = 9",
            ),
            "http.trusted_proxy_hops",
        ),
        (
            config(true).replace(
                "tcp://127.0.0.1:50001",
                "tcp://127.0.0.1:50001/path?query=yes",
            ),
            "electrum.endpoint",
        ),
        (
            config(true).replace("tcp://127.0.0.1:50001", "TCP://127.0.0.1:50001"),
            "electrum.endpoint",
        ),
        (
            config(true).replace("tcp://127.0.0.1:50001", "tcp://127.0.0.1:50001/"),
            "electrum.endpoint",
        ),
        (
            config(true).replace("tcp://127.0.0.1:50001", "tcp://127.0.0.1:0"),
            "electrum.endpoint",
        ),
        (
            config(true).replace("tcp://127.0.0.1:50001", "ssl://[::1]:50002"),
            "electrum.endpoint",
        ),
        (
            config(true).replace("tcp://127.0.0.1:50001", "ssl://-bad.example:50002"),
            "electrum.endpoint",
        ),
    ] {
        let output = run_check(&source, &[]);
        assert!(!output.status.success());
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(combined.contains(expected), "{combined}");
    }
}

#[test]
fn check_config_rejects_sqlx_invalid_database_options() {
    for database_url in [
        "postgres://paykit@127.0.0.1:5432/paykit?port=bogus",
        "postgres://paykit@127.0.0.1:5432/paykit?sslmode=bogus",
        "postgres://paykit@127.0.0.1:5432/paykit?sslmod=verify-full",
    ] {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("paykit-check-config-{nonce}.toml"));
        fs::write(&path, config(true)).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_paykit-server"))
            .arg("--check-config")
            .env("PAYKIT_CONFIG", &path)
            .env("PAYKIT_DATABASE_URL", database_url)
            .env("PAYKIT_MASTER_KEY", MASTER_KEY)
            .output()
            .unwrap();
        fs::remove_file(path).unwrap();
        assert!(!output.status.success());
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(combined.contains("PAYKIT_DATABASE_URL"), "{combined}");
        assert!(!combined.contains(database_url));
    }
}

#[test]
fn check_config_rejects_pending_setup_capacity_above_tokio_limit() {
    let source = format!(
        "{}\n[rate_limits]\nmax_pending_setup_flows = {}\n",
        config(true),
        tokio::sync::Semaphore::MAX_PERMITS + 1
    );
    let output = run_check(&source, &[]);
    assert!(!output.status.success());
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        combined.contains("rate_limits.max_pending_setup_flows"),
        "{combined}"
    );
}

#[test]
fn malformed_toml_error_does_not_echo_endpoint_source() {
    let sentinel = "tcp://endpoint-secret.example:50001";
    let source = config(true).replace(
        "endpoint = \"tcp://127.0.0.1:50001\"",
        &format!("endpoint = \"{sentinel}"),
    );
    let output = run_check(&source, &[]);
    assert!(!output.status.success());
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(combined.contains("configuration TOML is invalid"));
    assert!(!combined.contains(sentinel));
}

/// Starts the server after these `ulimit` options, and returns the first line of its log. There is no
/// database, so it comes no further.
fn first_log_line(limits: &str) -> Value {
    let path = std::env::temp_dir().join(format!("paykit-open-files-{}.toml", std::process::id()));
    fs::write(&path, config(true)).unwrap();
    let mut server = Command::new("sh")
        .args(["-c", &format!("ulimit {limits} && exec \"$0\"")])
        .arg(env!("CARGO_BIN_EXE_paykit-server"))
        .env("PAYKIT_CONFIG", &path)
        .env("PAYKIT_DATABASE_URL", DATABASE_URL)
        .env("PAYKIT_MASTER_KEY", MASTER_KEY)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let mut log = BufReader::new(server.stdout.take().unwrap());
    log.read_line(&mut line).unwrap();
    server.kill().unwrap();
    server.wait().unwrap();
    fs::remove_file(path).unwrap();
    serde_json::from_str(&line).unwrap()
}

#[test]
fn the_server_raises_its_limit_of_open_files() {
    for (limits, level, expected) in [
        ("-S -n 256", "INFO", 4_096),
        ("-S -n 8192", "INFO", 8_192),
        // The hard limit too. It starts all the same.
        ("-n 1024", "WARN", 1_024),
    ] {
        let line = first_log_line(limits);
        let fields = &line["fields"];
        assert_eq!(fields["event"], "paykit_server_open_files", "{line}");
        assert_eq!(line["level"], level, "{line}");
        assert_eq!(fields["limit"], expected, "{line}");
    }
}
