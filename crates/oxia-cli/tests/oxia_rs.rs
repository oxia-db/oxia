// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The `oxia-rs` binary, run as a process.

#![allow(clippy::unwrap_used, reason = "tests and developer tools may panic")]

use std::process::{Command, Output};

/// The start of the line that a server logs once it is ready, up to the port of the clients.
#[cfg(target_os = "linux")]
const PUBLIC_PORT: &str = r#"Started Grpc server grpc_server="public" bind_address=127.0.0.1:"#;

/// The one that follows it, of a data server, up to the port of the cluster.
#[cfg(target_os = "linux")]
const INTERNAL_PORT: &str = r#"Started Grpc server grpc_server="internal" bind_address=127.0.0.1:"#;

fn oxia_rs(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_oxia-rs"))
        .args(args)
        .output()
        .unwrap()
}

fn stdout(out: &Output) -> String {
    String::from_utf8(out.stdout.clone()).unwrap()
}

#[test]
fn test_version() {
    for args in [&["version"][..], &["--version"], &["-j", "version"]] {
        let out = oxia_rs(args);
        assert!(out.status.success());
        assert!(stdout(&out).starts_with("oxia-rs version "));
    }
}

#[test]
fn test_help() {
    let out = oxia_rs(&["--help"]);
    assert!(out.status.success());
    assert!(stdout(&out).contains("Usage: oxia-rs"));
}

#[test]
fn test_usage_error() {
    let out = oxia_rs(&["maelstrom"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(
        String::from_utf8(out.stderr)
            .unwrap()
            .contains("unrecognized subcommand 'maelstrom'")
    );
}

#[cfg(target_os = "linux")]
#[test]
fn test_write_error() {
    let full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_oxia-rs"))
        .arg("version")
        .stdout(full)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(
        String::from_utf8(out.stderr)
            .unwrap()
            .starts_with("Error: ")
    );
}

/// The data server serves until SIGTERM, then closes and exits 0.
#[cfg(target_os = "linux")]
#[test]
fn test_server_stops_on_sigterm() {
    let dir = TempDir::new("server-flags");
    let wal = dir.path("wal");
    let data = dir.path("db");
    let server = RunningServer::start(&[
        "server",
        "-p",
        "127.0.0.1:0",
        "-i",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--wal-dir",
        &wal,
        "--data-dir",
        &data,
        "--db-cache-size-mb",
        "1",
    ]);
    server.wait_for(INTERNAL_PORT);
    std::net::TcpStream::connect(("127.0.0.1", server.public_port())).unwrap();
    let logs = server.stop("TERM");
    assert!(logs.contains("Shutting down the data server"), "{logs}");
    // One for each port
    assert_eq!(logs.matches("Started Grpc server").count(), 2, "{logs}");
    let fields = [
        ("Component", "DATASERVER"),
        ("InstanceID", "unassigned"),
        ("Public Endpoint", "127.0.0.1:0"),
        ("Internal Endpoint", "127.0.0.1:0"),
        ("Metrics Endpoint", "http://127.0.0.1:0/metrics"),
        ("Pprof Endpoint", "disabled"),
        ("WAL Dir", &wal),
        ("Data Dir", &data),
    ];
    assert_banner(&logs, &fields);
}

/// At info, the lines of the calls that no shard serves name their client
/// themselves, as Go's do: no call has a span.
#[cfg(target_os = "linux")]
#[compio::test]
async fn test_server_names_the_client_of_a_call() {
    let dir = TempDir::new("server-clients");
    let server = RunningServer::start(&[
        "server",
        "-p",
        "127.0.0.1:0",
        "-i",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--wal-dir",
        &dir.path("wal"),
        "--data-dir",
        &dir.path("db"),
        "--db-cache-size-mb",
        "1",
    ]);
    server.wait_for(INTERNAL_PORT);
    let port = server.internal_port();
    call(
        port,
        "/replication.OxiaCoordination/Handshake",
        b"\x0a\x01a",
    )
    .await;
    call(port, "/replication.OxiaCoordination/GetInfo", b"").await;
    // Assignments that don't decode
    call(
        port,
        "/replication.OxiaCoordination/PushShardAssignments",
        b"\xff",
    )
    .await;
    let lines = [
        "Received Handshake request",
        "Received GetInfo request",
        "Received shard assignment request from coordinator",
        "Failed to provide shards assignments updates",
    ];
    assert_names_the_client(&server.stop("TERM"), &lines);
}

/// The data server of --sconfig takes the changes of the file, and leaves
/// out those that don't parse; SIGINT stops it too.
#[cfg(target_os = "linux")]
#[test]
fn test_server_with_sconfig() {
    let dir = TempDir::new("server-sconfig");
    let config = |level: &str| {
        format!(
            "server:\n  public:\n    bindAddress: \"127.0.0.1:0\"\n  internal:\n    \
             bindAddress: \"127.0.0.1:0\"\nstorage:\n  wal:\n    dir: \"{}\"\n  \
             database:\n    dir: \"{}\"\n    readCacheSizeMB: 1\nobservability:\n  metric:\n    \
             bindAddress: \"127.0.0.1:0\"\n  log:\n    level: \"{level}\"\n",
            dir.path("wal"),
            dir.path("db"),
        )
    };
    let path = dir.path("dataserver.yaml");
    std::fs::write(&path, config("info")).unwrap();
    let server = RunningServer::start(&["server", "--sconfig", &path]);
    server.wait_for(INTERNAL_PORT);

    std::fs::write(&path, "server: [").unwrap();
    server.wait_for("parse updated configuration file failed");
    std::fs::write(&path, config("debug")).unwrap();
    server.wait_for("configuration file has changed.");
    server.wait_for("reconfigured log options");
    server.stop("INT");
}

/// The command fails, with its error, on a configuration that it can't read,
/// parse or validate.
#[cfg(target_os = "linux")]
#[test]
fn test_server_returns_its_errors() {
    let dir = TempDir::new("server-errors");
    let invalid = dir.path("invalid.yaml");
    std::fs::write(&invalid, "server:\n  public: [invalid yaml syntax\n").unwrap();
    let same = dir.path("same");
    let cases: [(&[&str], &str); 3] = [
        (
            &["--sconfig", &dir.path("missing.yaml")],
            "No such file or directory",
        ),
        (&["--sconfig", &invalid], "yaml"),
        (
            &[
                "--data-dir",
                &same,
                "--wal-dir",
                &same,
                "-p",
                "127.0.0.1:0",
                "-i",
                "127.0.0.1:0",
                "-m",
                "127.0.0.1:0",
            ],
            "are the same directory",
        ),
    ];
    for (args, expected) in cases {
        let out = oxia_rs(&[&["server"][..], args].concat());
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        // No banner for a configuration that is refused, as in Go
        assert!(out.stdout.is_empty(), "{args:?}: {}", stdout(&out));
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(
            stderr.starts_with("Error: ") && stderr.contains(expected),
            "{args:?}: {stderr}"
        );
    }
}

/// The data server takes the flags beside its configuration file, for what the
/// file leaves out: here the directories, which it refuses.
#[test]
fn test_server_takes_the_flags_beside_its_config_file() {
    let dir = TempDir::new("server-flags-sconfig");
    let config = dir.path("dataserver.yaml");
    std::fs::write(&config, "server: { public: { bindAddress: nowhere } }\n").unwrap();
    let same = dir.path("same");
    let out = oxia_rs(&[
        "server",
        "--sconfig",
        &config,
        "--data-dir",
        &same,
        "--wal-dir",
        &same,
    ]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("are the same directory"), "{stderr}");
}

#[cfg(target_os = "linux")]
#[test]
fn test_standalone_stops_on_sigterm() {
    let dir = TempDir::new("standalone-flags");
    let wal = dir.path("wal");
    let data = dir.path("db");
    let server = RunningServer::start(&[
        "standalone",
        "-p",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--wal-dir",
        &wal,
        "--data-dir",
        &data,
        "--shards",
        "2",
        "--key-sorting",
        "natural",
        "--db-cache-size-mb",
        "1",
    ]);
    server.wait_for(PUBLIC_PORT);
    std::net::TcpStream::connect(("127.0.0.1", server.public_port())).unwrap();
    let logs = server.stop("TERM");
    assert!(
        logs.contains("Shutting down the standalone server"),
        "{logs}"
    );
    assert_eq!(logs.matches("Started Grpc server").count(), 1, "{logs}");
    let fields = [
        ("Component", "STANDALONE"),
        ("Public Endpoint", "127.0.0.1:0"),
        ("Metrics Endpoint", "http://127.0.0.1:0/metrics"),
        ("Pprof Endpoint", "disabled"),
        ("WAL Dir", &wal),
        ("Data Dir", &data),
    ];
    assert_banner(&logs, &fields);
}

/// A signal that comes during the start ends the process as one that comes after it.
#[cfg(target_os = "linux")]
#[test]
fn test_standalone_stops_on_sigterm_during_its_start() {
    let dir = TempDir::new("standalone-start");
    let server = RunningServer::start(&[
        "standalone",
        "-p",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--wal-dir",
        &dir.path("wal"),
        "--data-dir",
        &dir.path("db"),
        "--shards",
        "64",
    ]);
    server.wait_for("Starting Oxia standalone");
    server.stop("TERM");
}

/// The signals that come as the server closes don't kill it: it ends as one that got the first alone.
#[cfg(target_os = "linux")]
#[test]
fn test_standalone_closes_whatever_signals_follow_the_first() {
    use rustix::process::{Pid, Signal, kill_process};

    let dir = TempDir::new("standalone-signals");
    let mut server = RunningServer::start(&[
        "standalone",
        "-p",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--wal-dir",
        &dir.path("wal"),
        "--data-dir",
        &dir.path("db"),
        "--shards",
        "16",
    ]);
    server.wait_for(PUBLIC_PORT);
    let pid = Pid::from_child(&server.child);
    kill_process(pid, Signal::TERM).unwrap();
    let mut followed = 0;
    let status = loop {
        if let Some(status) = server.child.try_wait().unwrap() {
            break status;
        }
        kill_process(pid, [Signal::INT, Signal::TERM][followed % 2]).unwrap();
        followed += 1;
        std::thread::sleep(std::time::Duration::from_millis(1));
    };
    assert!(
        status.success(),
        "{status}: {}",
        server.output.lock().unwrap()
    );
    assert!(followed > 1, "it closed before the next signal");
    server.wait_for("Shutting down the standalone server");
}

/// As [`test_server_names_the_client_of_a_call`], for the public port.
#[cfg(target_os = "linux")]
#[compio::test]
async fn test_standalone_names_the_client_of_a_call() {
    let dir = TempDir::new("standalone-clients");
    let server = RunningServer::start(&[
        "standalone",
        "-p",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--wal-dir",
        &dir.path("wal"),
        "--data-dir",
        &dir.path("db"),
        "--db-cache-size-mb",
        "1",
    ]);
    server.wait_for(PUBLIC_PORT);
    // Of the namespace `a`, which there isn't
    call(
        server.public_port(),
        "/io.oxia.proto.v1.OxiaClient/GetShardAssignments",
        b"\x0a\x01a",
    )
    .await;
    let lines = ["Failed to add client for shards assignments notifications"];
    assert_names_the_client(&server.stop("TERM"), &lines);
}

#[cfg(target_os = "linux")]
#[test]
fn test_standalone_returns_its_errors() {
    let dir = TempDir::new("standalone-errors");
    let file = dir.path("file");
    std::fs::write(&file, "").unwrap();
    let wal = dir.path("wal");
    let out = oxia_rs(&[
        "standalone",
        "-p",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--data-dir",
        &file,
        "--wal-dir",
        &wal,
    ]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.starts_with("Error: failed to lead shard 0"),
        "{stderr}"
    );

    let out = oxia_rs(&["standalone", "--key-sorting", "random"]);
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains(r#"must be one of "natural" or "hierarchical""#),
        "{stderr}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn test_health_checks_the_readiness_of_a_standalone_server() {
    let dir = TempDir::new("health");
    let wal = dir.path("wal");
    let data = dir.path("db");
    let server = RunningServer::start(&[
        "standalone",
        "-p",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--wal-dir",
        &wal,
        "--data-dir",
        &data,
    ]);
    server.wait_for(PUBLIC_PORT);
    let port = format!("--port={}", server.public_port());
    let health =
        |args: &[&str]| oxia_rs(&[&["health", "--host=127.0.0.1", &port][..], args].concat());

    let out = health(&["--service=oxia-readiness"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let out = health(&[]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let out = health(&["--service=missing"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.starts_with("Error: ") && stderr.contains("unknown service"),
        "{stderr}"
    );
    // A local server is never behind the proxy of the environment
    for variable in ["HTTPS_PROXY", "HTTP_PROXY"] {
        let out = Command::new(env!("CARGO_BIN_EXE_oxia-rs"))
            .args(["health", "--host=127.0.0.1", &port])
            .env(variable, "http://127.0.0.1:1")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0), "{variable}: {out:?}");
    }
    server.stop("TERM");

    let out = health(&[]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
}

/// The coordinator serves until SIGTERM, then closes and exits 0.
#[cfg(target_os = "linux")]
#[test]
fn test_coordinator_stops_on_sigterm() {
    let dir = TempDir::new("coordinator-flags");
    let coordinator = RunningServer::start(&[
        "coordinator",
        "-p",
        "127.0.0.1:0",
        "-i",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--file-clusters-status-path",
        &dir.path("status.json"),
    ]);
    coordinator.wait_for(INTERNAL_PORT);
    let port = format!("--port={}", coordinator.internal_port());
    let health = oxia_rs(&["health", "--host=127.0.0.1", &port]);
    assert_eq!(health.status.code(), Some(0), "{health:?}");
    let logs = coordinator.stop("TERM");
    assert!(logs.contains("Shutting down the coordinator"), "{logs}");
    assert_eq!(logs.matches("Started Grpc server").count(), 2, "{logs}");
    let fields = [
        ("Component", "COORDINATOR"),
        ("Public Endpoint", "127.0.0.1:0"),
        ("Internal Endpoint", "127.0.0.1:0"),
        ("Metrics Endpoint", "http://127.0.0.1:0/metrics"),
        ("Pprof Endpoint", "disabled"),
    ];
    assert_banner(&logs, &fields);
}

/// The coordinator of --sconfig takes the changes of the file, and leaves out those that don't parse; with
/// JSON logs, it prints no banner; SIGINT stops it too.
#[cfg(target_os = "linux")]
#[test]
fn test_coordinator_with_sconfig() {
    let dir = TempDir::new("coordinator-sconfig");
    let config = |level: &str| {
        format!(
            "server: {{ public: {{ bindAddress: '127.0.0.1:0' }}, internal: {{ bindAddress: \
             '127.0.0.1:0' }} }}\nmetadata: {{ providerName: memory }}\nobservability: {{ metric: \
             {{ enabled: false }}, log: {{ level: {level} }} }}\n"
        )
    };
    let path = dir.path("coordinator.yaml");
    std::fs::write(&path, config("info")).unwrap();
    let coordinator = RunningServer::start(&["-j", "coordinator", "--sconfig", &path]);
    coordinator.wait_for("Started Grpc server");

    std::fs::write(&path, "server: [").unwrap();
    coordinator.wait_for("parse updated configuration file failed");
    std::fs::write(&path, config("debug")).unwrap();
    coordinator.wait_for("configuration file has changed.");
    coordinator.wait_for("reconfigured log options");
    assert_no_banner(&coordinator.stop("INT"));
}

/// The command fails, with its error, on a configuration that it can't read, parse or use.
#[cfg(target_os = "linux")]
#[test]
fn test_coordinator_returns_its_errors() {
    let dir = TempDir::new("coordinator-errors");
    let invalid = dir.path("invalid.yaml");
    std::fs::write(&invalid, "server:\n  public: [invalid yaml syntax\n").unwrap();
    let removed = dir.path("removed.yaml");
    std::fs::write(&removed, "server: { admin: {} }\n").unwrap();
    let ports = "-p=127.0.0.1:0 -i=127.0.0.1:0 -m=127.0.0.1:0";
    let missing = dir.path("missing.yaml");
    let outside_a_pod = format!("{ports} --metadata=configmap --k8s-namespace=oxia");
    let cases = [
        (format!("--sconfig={missing}"), "No such file or directory"),
        (format!("--sconfig={invalid}"), "yaml"),
        (
            format!("--sconfig={removed}"),
            "the key server.admin was removed",
        ),
        ("--metadata=raft".to_owned(), "must be one of"),
        (outside_a_pod, "no Kubernetes here"),
    ];
    for (args, expected) in cases {
        let args: Vec<&str> = ["coordinator"].into_iter().chain(args.split(' ')).collect();
        let out = oxia_rs(&args);
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(
            stderr.starts_with("Error: ") && stderr.contains(expected),
            "{args:?}: {stderr}"
        );
    }
}

/// With JSON logs, the data server prints no banner, which would break their
/// parsing.
#[cfg(target_os = "linux")]
#[test]
fn test_server_prints_no_banner_with_json_logs() {
    let dir = TempDir::new("server-json");
    let server = RunningServer::start(&[
        "-j",
        "server",
        "-p",
        "127.0.0.1:0",
        "-i",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--wal-dir",
        &dir.path("wal"),
        "--data-dir",
        &dir.path("db"),
        "--db-cache-size-mb",
        "1",
    ]);
    server.wait_for("Started Grpc server");
    let logs = server.stop("TERM");
    assert_no_banner(&logs);
}

/// With JSON logs, the standalone server prints no banner either.
#[cfg(target_os = "linux")]
#[test]
fn test_standalone_prints_no_banner_with_json_logs() {
    let dir = TempDir::new("standalone-json");
    let server = RunningServer::start(&[
        "standalone",
        "--log-json",
        "-p",
        "127.0.0.1:0",
        "-m",
        "127.0.0.1:0",
        "--wal-dir",
        &dir.path("wal"),
        "--data-dir",
        &dir.path("db"),
        "--db-cache-size-mb",
        "1",
    ]);
    server.wait_for("Started Grpc server");
    let logs = server.stop("TERM");
    assert_no_banner(&logs);
}

/// The banner is in `output`, with `fields` and the version, aligned as Go
/// aligns them.
#[cfg(target_os = "linux")]
fn assert_banner(output: &str, fields: &[(&str, &str)]) {
    assert!(output.starts_with("\n      ⣼⣦⡀   ⣀⣀⣀⣀⣀⣀"), "{output}");
    let build = stdout(&oxia_rs(&["version"]));
    let version = build
        .lines()
        .next()
        .unwrap()
        .strip_prefix("oxia-rs version ");
    let version = ("Version", version.unwrap());
    let width = fields.iter().map(|(name, _)| name.len()).max().unwrap();
    for (name, value) in fields.iter().chain([&version]) {
        let line = format!("    {name:<width$}  {value}");
        assert!(
            output.lines().any(|l| l.ends_with(&line)),
            "no {line:?} in {output}"
        );
    }
}

#[cfg(target_os = "linux")]
fn assert_no_banner(output: &str) {
    assert!(
        !output.contains("Component") && !output.contains('⣿'),
        "{output}"
    );
}

/// Calls `method` of the server on `port` with `message`, as the coordinator of
/// the instance `a` does, whatever the server answers.
#[cfg(target_os = "linux")]
async fn call(port: u16, method: &str, message: &'static [u8]) {
    use http::{HeaderMap, HeaderName, HeaderValue};
    use oxia_rpc::client::{Client, build_endpoint};

    let instance = (
        HeaderName::from_static("instance-id"),
        HeaderValue::from_static("a"),
    );
    let endpoint = build_endpoint(&format!("127.0.0.1:{port}"), None).unwrap();
    let client = Client::new(endpoint.connect_lazy());
    let headers = HeaderMap::from_iter([instance]);
    let _ = client.invoke(method, message.into(), headers, None).await;
}

/// Checks that each of the `lines` of `logs` has the address of the client, and
/// that none is in the span of a call.
#[cfg(target_os = "linux")]
fn assert_names_the_client(logs: &str, lines: &[&str]) {
    for line in lines {
        let line = format!("{line} peer=127.0.0.1:");
        assert!(logs.contains(&line), "no {line:?} in {logs}");
    }
    assert!(!logs.contains("grpc.server"), "{logs}");
}

/// A process of `oxia-rs`, whose output is collected as it comes.
#[cfg(target_os = "linux")]
struct RunningServer {
    child: std::process::Child,
    output: std::sync::Arc<std::sync::Mutex<String>>,
}

#[cfg(target_os = "linux")]
impl RunningServer {
    fn start(args: &[&str]) -> RunningServer {
        use std::io::Read;
        use std::process::Stdio;

        let mut child = Command::new(env!("CARGO_BIN_EXE_oxia-rs"))
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let output = std::sync::Arc::<std::sync::Mutex<String>>::default();
        let readers: [Box<dyn Read + Send>; 2] = [
            Box::new(child.stdout.take().unwrap()),
            Box::new(child.stderr.take().unwrap()),
        ];
        for mut reader in readers {
            let output = std::sync::Arc::clone(&output);
            std::thread::spawn(move || {
                let mut buffer = [0; 4096];
                while let Ok(read @ 1..) = reader.read(&mut buffer) {
                    let text = String::from_utf8_lossy(&buffer[..read]);
                    output.lock().unwrap().push_str(&text);
                }
            });
        }
        RunningServer { child, output }
    }

    /// Waits for `text` in the output of the process.
    fn wait_for(&self, text: &str) {
        for _ in 0..600 {
            if self.output.lock().unwrap().contains(text) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        panic!("no {text:?} in {}", self.output.lock().unwrap());
    }

    fn public_port(&self) -> u16 {
        self.port(PUBLIC_PORT)
    }

    fn internal_port(&self) -> u16 {
        self.port(INTERNAL_PORT)
    }

    /// The port of the address that the output has after `line`.
    fn port(&self, line: &str) -> u16 {
        let output = self.output.lock().unwrap();
        let (_, rest) = output.split_once(line).unwrap();
        let digits = rest.split(|c: char| !c.is_ascii_digit()).next().unwrap();
        digits.parse().unwrap()
    }

    /// Sends `signal` to the process, which must exit 0: its output.
    fn stop(mut self, signal: &str) -> String {
        let pid = self.child.id().to_string();
        let killed = Command::new("kill").args(["-s", signal, &pid]).status();
        assert!(killed.unwrap().success());
        let status = self.child.wait().unwrap();
        let output = self.output.lock().unwrap().clone();
        assert!(status.success(), "{status}: {output}");
        output
    }
}

/// A directory of the test's, removed after it.
struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(name: &str) -> TempDir {
        let dir = std::env::temp_dir().join(format!("oxia-rs-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }

    fn path(&self, name: &str) -> String {
        self.0.join(name).to_str().unwrap().to_owned()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
