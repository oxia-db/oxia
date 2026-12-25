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

use clap::Parser;

use oxia_shard::rpc::ReplicationRpcProvider;
use roble::FileFs;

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
    let mut defaults = Options::default();
    defaults.fill_defaults();
    assert_eq!(parse(&[]).options().unwrap(), defaults);
}

#[test]
fn test_cmd_pre_run_applies_retention_flags() {
    let cmd = parse(&[
        "--wal-retention-time",
        "5m",
        "--notifications-retention-time",
        "7m",
    ]);
    let storage = cmd.options().unwrap().storage;
    assert_eq!(storage.wal.retention, DurationFlag::from_secs(5 * 60));
    assert_eq!(
        storage.notification.retention,
        DurationFlag::from_secs(7 * 60)
    );
}

/// Each flag sets the option of its key of the configuration file. With both,
/// as Go's server reads the file over the options of the flags, the file wins,
/// and the flags give what it leaves out.
#[test]
fn test_server_command_line_flags() {
    let dir = TempDir::new("flags");
    let file = |name: &str, content: &str| {
        let path = dir.0.join(name);
        fs::write(&path, content).unwrap();
        path
    };
    let config = file("config.yaml", CONFIG);
    let expected = Options::read(&config).unwrap();

    assert_eq!(parse(FLAGS).options().unwrap(), expected);

    let sconfig = format!("--sconfig={}", file("empty.yaml", "").display());
    let cmd = parse(&[FLAGS, &[&sconfig]].concat());
    assert_eq!(cmd.options().unwrap(), expected);

    // The flags of other values than those of the file
    let sconfig = format!("--sconfig={}", config.display());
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
    let cmd = parse(&[&others[..], &[&sconfig]].concat());
    assert_ne!(cmd.flags(), expected);
    assert_eq!(cmd.options().unwrap(), expected);
}

#[test]
fn test_watch_config_publishes_the_changes_of_the_config_file() {
    let dir = std::env::temp_dir().join(format!("oxia-rs-sconfig-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("dataserver.yaml");
    let level = |level: &str| format!("observability:\n  log:\n    level: {level}\n");
    fs::write(&path, level("info")).unwrap();
    let (publish, mut options) = watch::channel(Options::read(&path).unwrap());
    watch_config(path.clone(), publish).unwrap();

    replace(&path, "server: [");
    thread::sleep(CONFIG_POLL_INTERVAL * 2);
    assert!(!options.has_changed().unwrap());
    replace(&path, &level("debug"));
    let changed = (0..100).any(|_| {
        thread::sleep(CONFIG_POLL_INTERVAL / 10);
        options.has_changed().unwrap()
    });
    assert!(changed);
    let current = options.borrow_and_update().clone();
    assert_eq!(current.observability.log.level, "debug");
    thread::sleep(CONFIG_POLL_INTERVAL * 2);
    assert!(!options.has_changed().unwrap());
    drop(options);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn test_catch_signals_keeps_the_signals_caught_during_the_start() {
    use rustix::process::{Signal, getpid, kill_process};

    let mut signals = catch_signals().unwrap();
    for signal in [Signal::TERM, Signal::INT].repeat(50) {
        kill_process(getpid(), signal).unwrap();
        assert_eq!(signals.blocking_recv(), Some(()));
    }
    assert!(signals.try_recv().is_err());
}

/// The process ends, with an error, once a task of a slot has panicked, though
/// no signal comes. It is a process of its own, which must not hang.
#[test]
fn test_serve_ends_the_process_when_a_slot_panics() {
    const CHILD: &str = "OXIA_TEST_CHILD_DIR";
    if let Some(dir) = std::env::var_os(CHILD) {
        let error = serve_until_a_panic(&PathBuf::from(dir)).unwrap_err();
        assert_eq!(error.to_string(), "data-0 panicked: a bug");
        return;
    }
    let dir = TempDir::new("slot-panics");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "server::tests::test_serve_ends_the_process_when_a_slot_panics",
            "--exact",
        ])
        .env(CHILD, &dir.0)
        .spawn()
        .unwrap();
    for _ in 0..600 {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "{status}");
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    child.kill().unwrap();
    panic!("the process goes on");
}

/// Runs a server whose first slot panics once the server serves.
fn serve_until_a_panic(dir: &std::path::Path) -> io::Result<()> {
    let mut options = Options::default();
    options.server.cores = 1;
    options.server.public.bind_address = "127.0.0.1:0".to_owned();
    options.server.internal.bind_address = "127.0.0.1:0".to_owned();
    options.observability.metric.bind_address = "127.0.0.1:0".to_owned();
    options.storage.database.dir = dir.join("db");
    options.storage.wal.dir = dir.join("wal");
    let (panic, panics) = tokio::sync::oneshot::channel::<()>();
    let panics = std::sync::Mutex::new(Some(panics));
    Runtime::block_on_compio(|_| async move {
        let server = Server::bootstrap(ServerConfig::with_rpc(
            options,
            FileFs,
            move |runtime, _| {
                let panics = panics.lock().unwrap().take().unwrap();
                let bug = async {
                    panics.await.unwrap();
                    panic!("a bug");
                };
                runtime.spawn(bug).detach();
                ReplicationRpcProvider::new(None, String::new)
            },
        ));
        let server = server.await.unwrap();
        panic.send(()).unwrap();
        serve(server, "data server", catch_signals()?).await
    })?
}

/// Replaces the file at `path` with `content` at once, as a rename, so that
/// the watch never reads it truncated.
fn replace(path: &std::path::Path, content: &str) {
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
