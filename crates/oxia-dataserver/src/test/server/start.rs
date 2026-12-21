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

/// The public port checks the authority of a call as the options say, and by
/// default: before any assignments, the check refuses every call.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_checks_the_authority_as_its_options_say() {
    let _ports = ports();
    let dir = DataDir::new("authority");
    let not_initialized = Status::from(ProtocolError::NotInitialized);
    let not_leader = Status::from(ProtocolError::NodeIsNotLeader);
    for (validation, status) in [(None, not_initialized), (Some(false), not_leader)] {
        let mut options = options(1, &dir);
        options.feature_flags.authority_validation = validation;
        let server = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap();
        let public_port = server.public_port();
        Runtime::block_on_compio(|runtime| async move {
            let client = connect(&runtime, public_port).await;
            let (call, _send) = start(&client, READ, &[], &[b"\x08\x05"]).await;
            assert_eq!(answer(call).await, expected(&[], &status), "{validation:?}");
        })
        .unwrap();
        server.close().unwrap();
    }
}

/// A server starts bound to the instance of its `MANIFEST`: the calls of the
/// cluster reach the shards on every core without a handshake.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_binds_the_cores_to_the_instance_of_the_manifest() {
    let _ports = ports();
    let dir = DataDir::new("manifest");
    Runtime::block_on_compio(|_| async {
        let mut manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
        assert!(manifest.set_instance_id("cluster-a").await.unwrap());
    })
    .unwrap();
    let new_shards = |_: &Runtime| serving(|_, end| end.close(ok()));
    let server = Server::start(options(2, &dir), new_shards).unwrap();
    let internal_port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        // A shard on each core
        for shard in [1, 2] {
            let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(shard)]).await;
            assert_eq!(answer(call).await, expected(&[], &ok()));
        }
    })
    .unwrap();
    server.close().unwrap();
}

/// The start fails with the address of the public port, which another socket
/// has, and frees the internal one as it returns. Go waits for it: a gRPC
/// server stopped before it served closes its listener later.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_releases_what_it_started_on_error() {
    let _ports = ports();
    let dir = DataDir::new("release");
    let public = StdListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let public_address = public.local_addr().unwrap().to_string();
    // Picked up front, to check that the start frees it
    let internal = StdListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let internal_address = internal.local_addr().unwrap();
    drop(internal);
    let mut options = options(2, &dir);
    options
        .server
        .public
        .bind_address
        .clone_from(&public_address);
    options.server.internal.bind_address = internal_address.to_string();
    let error = Server::start(options.clone(), |_: &Runtime| serving(drop_call)).unwrap_err();
    let failed = format!("failed to start the public gRPC server on {public_address}: ");
    assert!(error.to_string().starts_with(&failed), "{error}");
    drop(StdListener::bind(internal_address).unwrap());
    // A retry binds the same internal address and opens the same directory
    options.server.public.bind_address = "127.0.0.1:0".to_owned();
    let server = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap();
    assert_eq!(server.internal_port(), internal_address.port());
    server.close().unwrap();
}

/// The start fails with a TLS of the internal or the public port, or of the
/// metrics, that can't be configured, or with the address of the internal port
/// or of the metrics, which another socket has, and releases what it started: a
/// retry opens the same directory.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_releases_what_it_started_on_startup_error() {
    let _ports = ports();
    let dir = DataDir::new("startup");
    let invalid_tls = TlsOptions {
        enabled: Some(true),
        ..TlsOptions::default()
    };
    for (name, set) in [("internal", true), ("public", false)] {
        let mut invalid = options(1, &dir);
        match set {
            true => invalid.server.internal.tls = invalid_tls.clone(),
            false => invalid.server.public.tls = invalid_tls.clone(),
        }
        let error = Server::start(invalid, |_: &Runtime| serving(drop_call)).unwrap_err();
        let invalid = matches!(error, StartError::Tls(TlsError::InvalidTlsCertFile));
        assert!(invalid, "{name} tls: {error}");
        let server = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap();
        server.close().unwrap();
    }
    let internal = StdListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let internal_address = internal.local_addr().unwrap().to_string();
    let mut bound = options(1, &dir);
    bound
        .server
        .internal
        .bind_address
        .clone_from(&internal_address);
    let error = Server::start(bound.clone(), |_: &Runtime| serving(drop_call)).unwrap_err();
    let failed = format!("failed to start the internal gRPC server on {internal_address}: ");
    assert!(error.to_string().starts_with(&failed), "{error}");
    bound.server.internal.bind_address = "127.0.0.1:0".to_owned();
    let server = Server::start(bound, |_: &Runtime| serving(drop_call)).unwrap();
    server.close().unwrap();
    let mut invalid = options(1, &dir);
    invalid.observability.metric.tls = invalid_tls;
    let error = Server::start(invalid, |_: &Runtime| serving(drop_call)).unwrap_err();
    let invalid = matches!(error, StartError::Tls(TlsError::InvalidTlsCertFile));
    assert!(invalid, "metric tls: {error}");
    let server = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap();
    server.close().unwrap();
    let metrics = StdListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let metrics_address = metrics.local_addr().unwrap().to_string();
    let mut invalid = options(1, &dir);
    invalid
        .observability
        .metric
        .bind_address
        .clone_from(&metrics_address);
    let error = Server::start(invalid, |_: &Runtime| serving(drop_call)).unwrap_err();
    let failed = format!("failed to start the metrics server on {metrics_address}: ");
    assert!(error.to_string().starts_with(&failed), "{error}");
    let server = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap();
    server.close().unwrap();
}

/// The start fails when the `MANIFEST` can't be opened: its directory can't be
/// made under a file.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_fails_without_its_manifest() {
    let dir = DataDir::new("file");
    fs::create_dir_all(&dir.0).unwrap();
    let file = dir.0.join("file");
    fs::write(&file, b"").unwrap();
    let mut options = options(1, &dir);
    options.storage.database.dir = file.join("db");
    let error = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap_err();
    assert!(matches!(error, StartError::Manifest(_)), "{error}");
}

/// The start removes the snapshots that a previous run left, as Go's factory
/// does, and fails when it can't.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_new_fails_when_snapshots_cannot_be_removed() {
    let dir = DataDir::new("snapshots");
    fs::create_dir_all(&dir.0).unwrap();
    fs::write(dir.0.join("snapshots"), b"not a directory").unwrap();

    let error = Server::try_new(options(1, &dir)).unwrap_err();

    assert!(matches!(error, StartError::Snapshots(_)), "{error:?}");
    assert!(
        error
            .to_string()
            .starts_with("failed to delete database snapshots"),
        "{error}"
    );
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_new_fails_when_the_database_dir_is_under_a_file() {
    let dir = DataDir::new("database-under-file");
    fs::create_dir_all(&dir.0).unwrap();
    let file = dir.0.join("file");
    fs::write(&file, b"").unwrap();
    let mut options = options(1, &dir);
    options.storage.database.dir = file.join("db");

    let error = Server::try_new(options).unwrap_err();

    assert!(matches!(error, StartError::Snapshots(_)), "{error:?}");
}

/// The start fails when a core panics as it starts, once the cores that
/// started have ended.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_fails_when_a_core_panics() {
    let _ports = ports();
    let dir = DataDir::new("panic");
    let new_shards =
        |_: &Runtime| -> fn(i64, Entry<FakeShard>) -> FakeShard { panic!("the shards of a core") };
    let error = Server::start(options(2, &dir), new_shards).unwrap_err();
    assert_eq!(
        error.to_string(),
        "oxia-core-0 panicked: the shards of a core"
    );
}

/// The start fails once the process may open no more files: compio doesn't
/// start on the control thread. It runs in a process of its own, whose limit
/// of files it lowers.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_fails_when_compio_fails() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let dir = DataDir::new("compio");
        let _files = exhaust_files();
        let error = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap_err();
        let failed = io::Error::from(Errno::MFILE);
        let expected = format!("failed to start compio on oxia-control: {failed}");
        assert_eq!(error.to_string(), expected);
        return;
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_server_start_fails_when_compio_fails");
    let output = output(
        Command::new(std::env::current_exe().unwrap())
            .args([name.as_str(), "--exact"])
            .env(CHILD, "1"),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}
