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

use std::thread;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use clap::Parser;
use http::{HeaderMap, HeaderName};
use oxia_ctl::manifest::Manifest;
use oxia_proto::replication::{BecomeLeaderRequest, EntryId, HandshakeRequest, NewTermRequest};
use oxia_rpc::client::{Client, build_endpoint};
use oxia_rpc::headers::METADATA_INSTANCE_ID;
use oxia_rt::sleep;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tracing::field::{Field as LogField, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;

use super::*;

/// Every key that a flag has, with values that aren't the defaults.
const CONFIG: &str = r#"
server:
  public:
    bindAddress: "127.0.0.1:1"
    auth: { provider: "oidc", providerParams: "{}" }
    tls: { certFile: "cert", keyFile: "key", minVersion: 0x0303, maxVersion: 0x0304,
      trustedCaFile: "ca", insecureSkipVerify: true, clientAuth: true }
  internal:
    bindAddress: "127.0.0.1:2"
    tls: { certFile: "internal-cert", keyFile: "internal-key", minVersion: 0x0303,
      maxVersion: 0x0304, trustedCaFile: "internal-ca", insecureSkipVerify: true, clientAuth: true }
  cores: 3
replication:
  tls: { certFile: "peer-cert", keyFile: "peer-key", minVersion: 0x0303, maxVersion: 0x0304,
    trustedCaFile: "peer-ca", insecureSkipVerify: true, serverName: "peer" }
storage:
  wal: { dir: "logs", sync: false, retention: 5m, cacheSizeMB: 9 }
  database: { dir: "databases", readCacheSizeMB: 7 }
  notification: { retention: 7m }
observability:
  metric: { bindAddress: "127.0.0.1:3" }
"#;

/// The flags of [`CONFIG`].
const FLAGS: &[&str] = &[
    "--public-addr=127.0.0.1:1",
    "--internal-addr=127.0.0.1:2",
    "--metrics-addr=127.0.0.1:3",
    "--wal-dir=logs",
    "--wal-sync-data=false",
    "--wal-retention-time=5m",
    "--wal-cache-size-mb=9",
    "--notifications-retention-time=7m",
    "--data-dir=databases",
    "--db-cache-size-mb=7",
    "--cores=3",
    "--auth-provider-name=oidc",
    "--auth-provider-params={}",
    "--tls-cert-file=cert",
    "--tls-key-file=key",
    "--tls-min-version=0x0303",
    "--tls-max-version=0x0304",
    "--tls-trusted-ca-file=ca",
    "--tls-insecure-skip-verify",
    "--tls-client-auth",
    "--internal-tls-cert-file=internal-cert",
    "--internal-tls-key-file=internal-key",
    "--internal-tls-min-version=0x0303",
    "--internal-tls-max-version=0x0304",
    "--internal-tls-trusted-ca-file=internal-ca",
    "--internal-tls-insecure-skip-verify",
    "--internal-tls-client-auth",
    "--peer-tls-cert-file=peer-cert",
    "--peer-tls-key-file=peer-key",
    "--peer-tls-min-version=0x0303",
    "--peer-tls-max-version=0x0304",
    "--peer-tls-trusted-ca-file=peer-ca",
    "--peer-tls-insecure-skip-verify",
    "--peer-tls-server-name=peer",
];

#[derive(Debug, Parser)]
#[command(name = "oxia-rs")]
enum Root {
    Server(Cmd),
}

fn parse(args: &[&str]) -> Cmd {
    let args = ["oxia-rs", "server"]
        .into_iter()
        .chain(args.iter().copied());
    let Root::Server(cmd) = Root::try_parse_from(args).unwrap();
    cmd
}

#[test]
fn test_server_defaults() {
    let mut defaults = Config::default();
    defaults.fill_defaults();
    assert_eq!(parse(&[]).flags().complete().unwrap(), defaults);
}

#[test]
fn test_cmd_pre_run_applies_retention_flags() {
    let cmd = parse(&[
        "--wal-retention-time",
        "5m",
        "--notifications-retention-time",
        "7m",
    ]);
    let storage = cmd.flags().complete().unwrap().storage;
    assert_eq!(storage.wal.retention, DurationFlag::from_secs(5 * 60));
    assert_eq!(
        storage.notification.retention,
        DurationFlag::from_secs(7 * 60)
    );
}

/// Each flag sets the value of its key of the configuration file. With both, as
/// Go's server reads the file over the values of the flags, the file wins, and
/// the flags give what it leaves out.
#[test]
fn test_server_command_line_flags() {
    let dir = TempDir::new("flags");
    let file = |name: &str, content: &str| {
        let path = dir.0.join(name);
        fs::write(&path, content).unwrap();
        path
    };
    let path = file("config.yaml", CONFIG);
    let expected = Config::read(&path, Config::default()).unwrap();

    assert_eq!(parse(FLAGS).flags().complete().unwrap(), expected);

    let empty = file("empty.yaml", "");
    let config = Config::read(&empty, parse(FLAGS).flags());
    assert_eq!(config.unwrap(), expected);

    // The flags of other values than those of the file
    let others: Vec<String> = FLAGS
        .iter()
        .map(|flag| match flag.split_once('=') {
            Some((flag, "false")) => format!("{flag}=true"),
            Some((flag, value)) if value.parse::<i64>().is_ok() => format!("{flag}=9"),
            Some((flag, value)) if value.starts_with("0x") => format!("{flag}=0x0305"),
            Some((flag, "5m" | "7m")) => format!("{flag}=9m"),
            Some((flag, _)) => format!("{flag}=other"),
            None => format!("{flag}=false"),
        })
        .collect();
    let others: Vec<&str> = others.iter().map(String::as_str).collect();
    let flags = parse(&others).flags();
    assert_ne!(flags, expected);
    assert_eq!(Config::read(&path, flags).unwrap(), expected);
}

/// Unlike in Go, a flag wins over a `false` of the file, but for the sync of
/// the log. What has no flag stays as the file says.
#[test]
fn test_server_flags_with_a_false_and_the_keys_without_a_flag() {
    let dir = TempDir::new("no-flags");
    let path = dir.0.join("config.yaml");
    let yaml = r#"
server:
  public:
    tls: { enabled: false, cipherSuites: [0xc02f], insecureSkipVerify: false, clientAuth: false }
storage:
  wal: { sync: false }
scheduler:
  checksum: { interval: 11m }
featureFlags: { authorityValidation: false }
observability:
  metric: { enabled: false }
  log: { level: "warn" }
"#;
    fs::write(&path, yaml).unwrap();
    let mut expected = Config::read(&path, Config::default()).unwrap();
    expected.server.public.tls.insecure_skip_verify = true;
    expected.server.public.tls.client_auth = true;

    let cmd = parse(&[
        "--tls-insecure-skip-verify",
        "--tls-client-auth",
        "--wal-sync-data=true",
    ]);

    assert_eq!(Config::read(&path, cmd.flags()).unwrap(), expected);
}

#[compio::test]
async fn test_instance_id_of_the_manifest() {
    let dir = TempDir::new("instance-id");
    let manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
    manifest.set_instance_id("instance-1").await.unwrap();

    assert_eq!(instance_id(&dir.0).await, "instance-1");
}

#[compio::test]
async fn test_instance_id_unassigned() {
    let dir = TempDir::new("unassigned");
    assert_eq!(instance_id(&dir.0).await, "unassigned");
}

#[compio::test]
async fn test_instance_id_unknown() {
    let dir = TempDir::new("unknown");
    fs::write(dir.0.join("MANIFEST"), "{not-json").unwrap();
    assert_eq!(instance_id(&dir.0).await, "unknown");
}

/// The changes that a data server applies, from the flags and the file that it started with.
#[compio::test]
async fn test_watch_config_applies_the_changes_of_the_config_file() {
    let dir = TempDir::new("sconfig");
    let path = dir.0.join("dataserver.yaml");
    let level = |level: &str| format!("observability:\n  log:\n    level: {level}\n");
    fs::write(&path, level("info")).unwrap();
    let flags = parse(&["--wal-dir=logs"]).flags();
    let (publish, mut changes) = unbounded_channel();
    let apply = |config| publish.send(config).unwrap();
    let (ctx, content) = (CancellationToken::new(), fs::read(&path).ok());
    // Before the watch begins
    fs::write(&path, level("warn")).unwrap();

    let watching = watch_config(&ctx, &path, &flags, content, apply);
    let edits = async {
        let mut applied = async |expected: &str| {
            let current: Config = changes.recv().await.unwrap();
            assert_eq!(current.observability.log.level, expected);
            // The flags still fill what the file leaves out
            assert_eq!(current.storage.wal.dir, Path::new("logs"));
        };
        applied("warn").await;

        // Refused, then saved again: the empty file, a configuration too, is not one to apply
        fs::write(&path, "server: [").unwrap();
        sleep(SETTLED).await;
        fs::write(&path, "").unwrap();
        fs::write(&path, level("debug")).unwrap();
        applied("debug").await;

        // Gone, then back
        fs::remove_file(&path).unwrap();
        sleep(SETTLED).await;
        replace(&path, &level("error"));
        applied("error").await;

        // Saved with the same content
        replace(&path, &level("error"));
        sleep(SETTLED).await;
        assert!(changes.try_recv().is_err());
        ctx.cancel();
    };
    tokio::join!(watching, edits);
}

/// Without a watch, as when the system gives no more, the server serves.
#[compio::test]
async fn test_watch_config_returns_when_the_file_cant_be_watched() {
    let (ctx, path) = (
        CancellationToken::new(),
        Path::new("/nonexistent/oxia.yaml"),
    );
    let apply = |_| unreachable!("nothing tells of a change");
    watch_config(&ctx, path, &Config::default(), None, apply).await;
}

/// Longer than a change of the file takes to be applied.
const SETTLED: Duration = Duration::from_secs(1);

/// The process ends once a task of a slot has panicked, with the message of the panic: here a
/// leader's, as it logs that its follower is away.
#[compio::test]
async fn test_exec_ends_the_process_when_a_slot_panics() {
    assert_exits_on_a_bug(
        "test_exec_ends_the_process_when_a_slot_panics",
        "Error while pushing entries to follower",
    )
    .await;
}

/// So it does once a task of the main thread has: here the one that applies the changes of the
/// configuration, as it logs one.
#[compio::test]
async fn test_exec_ends_the_process_when_a_task_panics() {
    assert_exits_on_a_bug(
        "test_exec_ends_the_process_when_a_task_panics",
        "configuration file has changed",
    )
    .await;
}

/// Runs the test `test` again, in a process of its own, which runs the command as the binary does,
/// with a logger that panics on the line `bug`.
async fn assert_exits_on_a_bug(test: &str, bug: &'static str) {
    if let Some(dir) = std::env::var_os(CHILD) {
        oxia_panic::exit_on_panic();
        let ended = exec_with_a_bug(Path::new(&dir), bug).await;
        println!("the command returned {ended:?}");
        return;
    }
    let output = run_alone(test);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(!stdout.contains("the command returned"), "{stdout}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("a bug"), "{stderr}");
}

/// Where the child process of [`run_alone`] keeps its files.
const CHILD: &str = "OXIA_TEST_CHILD_DIR";

/// Runs the test `test` alone, in a process of its own, which must not hang.
fn run_alone(test: &str) -> std::process::Output {
    let dir = TempDir::new(test);
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([&format!("server::tests::{test}"), "--exact", "--nocapture"])
        .env(CHILD, &dir.0)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    for _ in 0..600 {
        if child.try_wait().unwrap().is_some() {
            return child.wait_with_output().unwrap();
        }
        thread::sleep(Duration::from_millis(100));
    }
    child.kill().unwrap();
    panic!("the process goes on");
}

/// Runs the command on the files of `dir`, with a logger that panics on the line `bug`. Once the
/// server serves, its shard gets a follower that is away, and its configuration changes.
async fn exec_with_a_bug(dir: &Path, bug: &'static str) -> io::Result<()> {
    let (started, mut port) = unbounded_channel();
    let logger = tracing_subscriber::registry().with(BuggyLogger { bug, started });
    logger.init();
    let path = dir.join("config.yaml");
    let config = format!(
        "server: {{ cores: 1, public: {{ bindAddress: '127.0.0.1:0' }}, internal: {{ bindAddress: '127.0.0.1:0' }} }}\n\
         storage: {{ wal: {{ dir: '{0}/wal' }}, database: {{ dir: '{0}/db' }} }}\n\
         observability: {{ metric: {{ bindAddress: '127.0.0.1:0' }} }}\n",
        dir.display()
    );
    fs::write(&path, &config).unwrap();
    let cmd = parse(&[&format!("--sconfig={}", path.display())]);
    let change = async {
        lead_with_a_follower(port.recv().await.unwrap()).await;
        replace(&path, &format!("{config}# changed\n"));
        std::future::pending().await
    };
    tokio::select! {
        ended = cmd.exec(None::<&mut Vec<u8>>) => ended,
        () = change => unreachable!("it waits for ever"),
    }
}

/// A logger that panics on the lines that start with `bug`, and gives the internal port of the
/// server once it has started.
struct BuggyLogger {
    bug: &'static str,
    started: UnboundedSender<u16>,
}

impl<S: Subscriber> Layer<S> for BuggyLogger {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut line = Line::default();
        event.record(&mut line);
        assert!(!line.message.starts_with(self.bug), "a bug");
        if let Some(port) = line.internal_port {
            let _ = self.started.send(port);
        }
    }
}

#[derive(Default)]
struct Line {
    message: String,
    internal_port: Option<u16>,
}

impl Visit for Line {
    fn record_u64(&mut self, field: &LogField, value: u64) {
        if field.name() == "internal_port" {
            self.internal_port = u16::try_from(value).ok();
        }
    }

    fn record_debug(&mut self, field: &LogField, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

/// Has the shard 0 of the server on `port` lead, with a follower that it then calls.
async fn lead_with_a_follower(port: u16) {
    let endpoint = build_endpoint(&format!("127.0.0.1:{port}"), None).unwrap();
    let client = Client::new(endpoint.connect_lazy());
    let instance = [(METADATA_INSTANCE_ID, "instance-1")];
    let instance = instance.map(|(name, id)| (HeaderName::from_static(name), id.parse().unwrap()));
    let instance = HeaderMap::from_iter(instance);
    let call = async |method: &str, request: Bytes| {
        let path = format!("/replication.OxiaCoordination/{method}");
        client.invoke(&path, request, instance.clone(), None).await
    };
    let handshake = HandshakeRequest {
        instance_id: "instance-1".into(),
        ..HandshakeRequest::default()
    };
    let new_term = NewTermRequest {
        namespace: "default".into(),
        term: 1,
        ..NewTermRequest::default()
    };
    let no_entry = EntryId {
        term: -1,
        offset: -1,
        ..EntryId::default()
    };
    let become_leader = BecomeLeaderRequest {
        namespace: "default".into(),
        term: 1,
        replication_factor: 2,
        follower_maps: [("127.0.0.1:1".to_owned(), no_entry)].into_iter().collect(),
        ..BecomeLeaderRequest::default()
    };
    for (method, request) in [
        ("Handshake", handshake.encode_to_bytes()),
        ("NewTerm", new_term.encode_to_bytes()),
    ] {
        call(method, request).await.unwrap();
    }
    // The leader calls its follower meanwhile, whatever this answers
    let _ = call("BecomeLeader", become_leader.encode_to_bytes()).await;
}

/// Replaces the file at `path` with `content` at once, as a rename, so that
/// the watch never reads it truncated.
fn replace(path: &Path, content: &str) {
    let written = path.with_extension("tmp");
    fs::write(&written, content).unwrap();
    fs::rename(&written, path).unwrap();
}

/// A directory of the test's, removed after it.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> TempDir {
        let dir = std::env::temp_dir().join(format!("oxia-rs-{name}-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
