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

use super::fixtures::*;
use super::*;

/// A negative interval of the checksums turns them off, as in Go.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_new_without_the_checksums() {
    let _ports = ports();
    let dir = DataDir::new("no-checksums");
    let mut options = options(1, &dir);
    options.scheduler.checksum.interval = oxia_common::option::Duration::from_secs(-1);
    let server = Server::try_new(options).unwrap();
    server.close().unwrap();
}

/// The start fills the defaults, as Go's `New`: the database goes in
/// `./data/db`. It runs in a process of its own, as it changes the current
/// directory.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_fills_the_defaults() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let mut options = Options::default();
        options.server.cores = 1;
        options.server.public.bind_address = "127.0.0.1:0".to_owned();
        options.server.internal.bind_address = "127.0.0.1:0".to_owned();
        options.observability.metric.bind_address = "127.0.0.1:0".to_owned();
        let server = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap();
        server.close().unwrap();
        assert!(Path::new("data/db/MANIFEST").exists());
        return;
    }
    let dir = DataDir::for_child("defaults");
    fs::create_dir(&dir.0).unwrap();
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_server_start_fills_the_defaults");
    let output = output(
        Command::new(std::env::current_exe().unwrap())
            .args([name.as_str(), "--exact"])
            .env(CHILD, "1")
            .current_dir(&dir.0),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

/// The start refuses a WAL in the directory of the database, before it
/// writes anything, the `MANIFEST` included.
#[test]
fn test_server_start_rejects_same_wal_and_data_dir() {
    let dir = DataDir::new("same-dir");
    let mut options = options(1, &dir);
    options.storage.wal.dir.clone_from(&dir.0);

    let error = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap_err();

    assert!(matches!(error, StartError::Options(_)), "{error:?}");
    assert!(
        error.to_string().contains("are the same directory"),
        "{error}"
    );
    assert!(!dir.0.exists());
}

/// Each way to start a server refuses the options that don't validate, before it
/// writes anything.
#[test]
fn test_server_new_rejects_invalid_options() {
    let dir = DataDir::new("invalid-options");
    let mut options = options(1, &dir);
    options.storage.wal.dir.clone_from(&dir.0);
    let check = |started: Result<Server, StartError>| {
        let error = started.unwrap_err();
        assert!(matches!(error, StartError::Options(_)), "{error:?}");
    };

    check(Server::try_new(options.clone()));
    check(Server::try_new_with_replication_rpc(
        options.clone(),
        |_, _| -> Rc<FakeReplicationRpc> { unreachable!("the options don't validate") },
    ));
    let (_options, watched) = tokio::sync::watch::channel(options);
    check(Server::try_new_with_options_watch(watched));
    assert!(!dir.0.exists());
}

/// As Go's, but from the level `error`, and back to it: the logger is the
/// process's, which the other tests log to.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_reconfigures_log_level() {
    let _ports = ports();
    let dir = DataDir::new("reconfigure");
    let options = options(1, &dir);
    oxia_common::logging::configure_logger(tracing::Level::ERROR, false);
    let (publish, watch) = tokio::sync::watch::channel(options.clone());
    let server = Server::try_new_with_options_watch(watch).unwrap();
    assert!(!tracing::enabled!(tracing::Level::DEBUG));
    let publish_log_level = |level: &str| {
        let mut updated = options.clone();
        level.clone_into(&mut updated.observability.log.level);
        publish.send(updated).unwrap();
    };
    let eventually = |enabled: bool| {
        for _ in 0..1000 {
            if tracing::enabled!(tracing::Level::DEBUG) == enabled {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("the level of the logs didn't change");
    };

    publish_log_level("debug");
    eventually(true);
    publish_log_level("DEBUG");
    thread::sleep(Duration::from_millis(100));
    assert!(tracing::enabled!(tracing::Level::DEBUG));
    publish_log_level("error");
    eventually(false);
    server.close().unwrap();
}
