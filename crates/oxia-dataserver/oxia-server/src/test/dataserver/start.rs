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

use std::fs::{self, File};
use std::iter;
use std::net::{Ipv4Addr, TcpListener};
use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use http::HeaderMap;
use oxia_auth::{METADATA_AUTHORIZATION_KEY, PROVIDER_OIDC};
use oxia_db::tests::CapturedLogs;
use oxia_error::{Code, ProtocolError};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::replication::{KeySortingType, NewTermRequest, NewTermResponse};
use oxia_rpc::client::{Client, build_endpoint};
use oxia_rt::spawn;
use oxia_shard::replication::InstanceIdSource;
use oxia_shard::replication::tests::FakeReplicationProvider;
use oxia_tls::{ClientTlsConfig, TlsOptions};
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

use super::fixtures::{
    DataDir, HEALTH_CHECK, NEW_TERM, READ, WRITE, are_free, authenticate, bind_instance, boot,
    config, connect, coordinate, get_metrics, health, new_server, new_term_request, ports,
    run_alone, standalone, standalone_in, start, value,
};
use crate::config::Config;
use crate::error::DataServerError;
use crate::{CancellationToken, DataServer, InitialShards, Lifecycle};

/// The only shard of a server that has initial ones.
const ONE_SHARD: InitialShards = InitialShards {
    count: 1,
    key_sorting: KeySortingType::HIERARCHICAL,
    notifications_enabled: true,
};

/// A server starts bound to the instance of its `MANIFEST`: the calls of the
/// cluster reach the shards on every slot without a handshake.
#[compio::test]
async fn test_server_start_binds_the_slots_to_the_instance_of_the_manifest() {
    let _ports = ports();
    let dir = DataDir::new("slots-manifest");
    bind_instance(&dir).await;

    let mut server = boot(new_server(config(2, &dir))).await.unwrap();
    let client = connect(server.internal_port().unwrap());
    for shard in [1, 2] {
        let request = NewTermRequest {
            shard,
            ..new_term_request(1)
        };
        let _: NewTermResponse = coordinate(&client, NEW_TERM, &request).await;
    }
    server.close().await.unwrap();
}

/// The metrics are those of the process, on the port of the configuration, until the
/// server has closed, unless they are disabled.
#[compio::test]
async fn test_server_start_serves_the_metrics() {
    let _ports = ports();
    let dir = DataDir::new("slots-metrics");
    let mut config = config(1, &dir);
    let mut server = boot(new_server(config.clone())).await.unwrap();
    let port = server.metrics_port().unwrap();
    let metrics = get_metrics(port);
    assert!(metrics.starts_with("HTTP/1.1 200 OK\r\n"), "{metrics}");
    // Made at zero for each method that the server has
    let started = value(
        &metrics,
        "grpc_server_started_total",
        &["grpc_method=\"NewTerm\""],
    );
    assert!(started.is_some(), "{metrics}");
    server.close().await.unwrap();
    assert!(are_free([port, port]));

    config.observability.metric.enabled = Some(false);
    let mut server = boot(new_server(config)).await.unwrap();
    assert_eq!(server.metrics_port(), None);
    server.close().await.unwrap();
}

/// A start that fails says why, and has ended what it started: its ports are
/// free, and the next start opens the same directory.
#[compio::test]
async fn test_server_start_releases_what_it_started_on_error() {
    /// What a case sets in the configuration, with the address of another server.
    type Set = fn(&mut Config, String);
    fn invalid_tls() -> TlsOptions {
        TlsOptions {
            enabled: Some(true),
            ..TlsOptions::default()
        }
    }
    let cases: [(Set, &str); 12] = [
        (
            |config, _| {
                let storage = &mut config.storage;
                storage.wal.dir.clone_from(&storage.database.dir);
            },
            "same directory",
        ),
        (
            |config, taken| config.server.public.bind_address = taken,
            "failed to start the public gRPC server on 127.0.0.1:",
        ),
        (
            |config, taken| config.server.internal.bind_address = taken,
            "failed to start the internal gRPC server on 127.0.0.1:",
        ),
        (|config, _| config.server.public.tls = invalid_tls(), "cert"),
        (
            |config, _| config.server.internal.tls = invalid_tls(),
            "cert",
        ),
        (
            |config, _| {
                config.replication.tls = TlsOptions {
                    min_version: 0x0301,
                    ..invalid_tls()
                }
            },
            "version",
        ),
        (
            |config, _| {
                config.replication.tls = TlsOptions {
                    enabled: Some(true),
                    trusted_ca_file: "/missing-ca.pem".to_owned(),
                    ..TlsOptions::default()
                }
            },
            "No such file",
        ),
        (
            |config, _| config.server.public.auth.provider = "ldap".to_owned(),
            "not implemented: authentication provider",
        ),
        (
            |config, _| config.server.internal.auth.enabled = Some(true),
            "not implemented: authentication provider",
        ),
        (
            |config, _| {
                config.server.public.auth.provider = PROVIDER_OIDC.to_owned();
                config.server.public.auth.provider_params = "{}".to_owned();
            },
            "empty issuer URL",
        ),
        (
            |config, taken| config.observability.metric.bind_address = taken,
            "failed to start the metrics server on 127.0.0.1:",
        ),
        (
            |config, _| config.observability.metric.tls = invalid_tls(),
            "cert",
        ),
    ];
    let _ports = ports();
    let dir = DataDir::new("slots-error");
    let other = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let taken = other.local_addr().unwrap().to_string();
    // Picked up front, to check that the start frees them
    let picked = [(); 2].map(|()| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let picked = picked.map(|socket| socket.local_addr().unwrap().port());
    for (set, reason) in cases {
        let mut failing = config(2, &dir);
        let [public, internal] = picked.map(|port| format!("127.0.0.1:{port}"));
        failing.server.public.bind_address = public;
        failing.server.internal.bind_address = internal;
        let valid = failing.clone();
        set(&mut failing, taken.clone());
        let started = boot(new_server(failing)).await;
        let error = started.unwrap_err().to_string();
        assert!(error.contains(reason), "{reason}: {error}");
        assert!(are_free(picked), "{reason}");

        let started = boot(new_server(valid)).await;
        let mut server = started.unwrap();
        let served = [
            server.public_port().unwrap(),
            server.internal_port().unwrap(),
        ];
        assert_eq!(served, picked);
        server.close().await.unwrap();
    }
}

/// Two servers never share a port, though the slots of each do, with
/// `SO_REUSEPORT`: each would get a part of the clients of the other.
#[compio::test]
async fn test_server_start_fails_on_the_port_of_another_server() {
    let _ports = ports();
    let dir = DataDir::new("slots-first");
    let other = DataDir::new("slots-second");
    let mut first = boot(new_server(config(2, &dir))).await.unwrap();
    for port in [first.public_port().unwrap(), first.internal_port().unwrap()] {
        let address = format!("127.0.0.1:{port}");
        let mut public = config(2, &other);
        public.server.public.bind_address.clone_from(&address);
        let mut internal = config(2, &other);
        internal.server.internal.bind_address = address;
        for config in [public, internal] {
            let error = boot(new_server(config)).await.unwrap_err();
            assert!(
                matches!(error, DataServerError::BindFailed { .. }),
                "{error}"
            );
        }
    }
    first.close().await.unwrap();
}

/// Nor do the two ports of one server.
#[compio::test]
async fn test_server_start_fails_with_one_address_for_both_ports() {
    let _ports = ports();
    let dir = DataDir::new("slots-one-port");
    let picked = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = picked.local_addr().unwrap().to_string();
    drop(picked);
    let mut config = config(2, &dir);
    config.server.public.bind_address.clone_from(&address);
    config.server.internal.bind_address = address;
    let error = boot(new_server(config)).await.unwrap_err().to_string();
    assert!(error.contains("two servers listen on port"), "{error}");
}

/// It writes nothing, the `MANIFEST` included, and starts no slot.
#[compio::test]
async fn test_server_start_rejects_same_wal_and_data_dir() {
    let dir = DataDir::new("slots-same-dir");
    let mut config = config(1, &dir);
    config.storage.wal.dir.clone_from(&dir.0);
    let replication_provider =
        |_: Option<ClientTlsConfig>, _: InstanceIdSource| -> Rc<FakeReplicationProvider> {
            unreachable!("the configuration is refused")
        };
    let started = boot(new_server(config.clone()).replication_provider(replication_provider)).await;
    let without_coordinator = boot(standalone(config, ONE_SHARD)).await;
    for started in [started.map(drop), without_coordinator.map(drop)] {
        let error = started.unwrap_err();
        assert!(
            matches!(error, DataServerError::DirectoryConflict { .. }),
            "{error}"
        );
        assert!(error.to_string().contains("are the same directory"));
    }
    assert!(!dir.0.exists());
}

/// The database goes in `./data/db`, as Go's `New` puts it.
#[compio::test]
async fn test_server_start_fills_the_defaults() {
    let dir = DataDir::for_child("slots-defaults");
    if run_alone(module_path!(), "test_server_start_fills_the_defaults", &dir) {
        return;
    }
    let mut config = Config::default();
    config.server.cores = 1;
    config.server.public.bind_address = "127.0.0.1:0".to_owned();
    config.server.internal.bind_address = "127.0.0.1:0".to_owned();
    config.observability.metric.bind_address = "127.0.0.1:0".to_owned();
    let mut server = boot(new_server(config)).await.unwrap();
    server.close().await.unwrap();
    assert!(Path::new("data/db/MANIFEST").exists());
}

/// The public port checks the authority of a call as the configuration says, and by
/// default: before any assignments, the check refuses every call, even a `Read` whose
/// message doesn't decode, where Go refuses the message.
#[compio::test]
async fn test_server_start_checks_the_authority_as_its_options_say() {
    let _ports = ports();
    let dir = DataDir::new("slots-authority");
    for (validation, refused, undecoded_code) in [
        (None, ProtocolError::NotInitialized, Code::Unavailable),
        (Some(false), ProtocolError::NodeIsNotLeader, Code::Internal),
    ] {
        let mut config = config(1, &dir);
        config.feature_flags.authority_validation = validation;
        let mut server = boot(new_server(config)).await.unwrap();
        let client = connect(server.public_port().unwrap());
        let read = start(&client, READ, &[], &[b"\x08\x05"]).await;
        let error = ProtocolError::from_status(&read.end().await.unwrap_err());
        assert_eq!(error, Some(refused), "{validation:?}");
        let undecoded = start(&client, READ, &[], &[b"\xff"]).await;
        let status = undecoded.end().await.unwrap_err();
        assert_eq!(status.code(), undecoded_code, "{validation:?}: {status}");
        server.close().await.unwrap();
    }
}

/// The public port checks the authority of a call before its shard, whatever its method, where Go
/// checks the shard first if it is optional, or in the headers of a `WriteStream`.
#[compio::test]
async fn test_server_start_checks_the_authority_before_the_shard() {
    const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
    const CREATE_SESSION: &str = "/io.oxia.proto.v1.OxiaClient/CreateSession";
    let _ports = ports();
    let dir = DataDir::new("slots-authority-first");
    let mut server = boot(new_server(config(1, &dir))).await.unwrap();
    let client = connect(server.public_port().unwrap());
    let named = [("shard-id", "5"), ("namespace", "default")];
    for (path, fields, messages) in [
        (WRITE, &[][..], &[&b""[..]][..]),
        (READ, &[], &[b""]),
        (WRITE_STREAM, &[], &[]),
        (WRITE_STREAM, &named[..1], &[]),
        (WRITE, &[], &[b"\x08\x05"]),
        (READ, &[], &[b"\x08\x05"]),
        (WRITE_STREAM, &named, &[]),
        (CREATE_SESSION, &[], &[b""]),
    ] {
        let answer = start(&client, path, fields, messages).await;
        let status = answer.end().await.unwrap_err();
        let error = ProtocolError::from_status(&status);
        assert_eq!(
            error,
            Some(ProtocolError::NotInitialized),
            "{path} {fields:?}: {status}"
        );
    }
    server.close().await.unwrap();
}

#[compio::test]
async fn test_server_start_fails_without_its_manifest() {
    let dir = DataDir::new("slots-file");
    fs::create_dir_all(&dir.0).unwrap();
    let file = dir.0.join("file");
    fs::write(&file, b"").unwrap();
    let mut config = config(1, &dir);
    config.storage.database.dir = file.join("db");
    let error = boot(new_server(config)).await.unwrap_err();
    assert!(
        matches!(error, DataServerError::ControlFailed(_)),
        "{error}"
    );
}

/// The start fails with an error wherever the process may open no more files, a
/// slot's included, and starts once it may open enough. It runs in a process of
/// its own, whose limit of files it lowers.
#[compio::test]
async fn test_server_start_fails_without_files_to_open() {
    let dir = DataDir::for_child("slots-files");
    if run_alone(
        module_path!(),
        "test_server_start_fails_without_files_to_open",
        &dir,
    ) {
        return;
    }
    let limit = getrlimit(Resource::Nofile);
    let current = Some(256);
    setrlimit(Resource::Nofile, Rlimit { current, ..limit }).unwrap();
    let mut held: Vec<_> = iter::from_fn(|| File::open("/dev/null").ok()).collect();
    let mut failed_slots = 0;
    let mut server = loop {
        match boot(new_server(config(1, &dir))).await {
            Ok(server) => break server,
            Err(DataServerError::SlotFailed(_)) => failed_slots += 1,
            Err(_) => {}
        }
        held.pop().expect("the server starts with 256 files");
    };
    assert!(failed_slots > 0);
    server.close().await.unwrap();
}

/// The start fails when a slot panics as it starts, once the slots that
/// started have ended, and the log says why too.
#[compio::test]
async fn test_server_start_fails_when_a_slot_panics() {
    let logs = CapturedLogs::new(tracing::Level::ERROR);
    let _ports = ports();
    let dir = DataDir::new("slots-panic");
    let config = config(2, &dir);
    let started = boot(new_server(config).replication_provider(
        |_, _| -> Rc<FakeReplicationProvider> { panic!("the calls of a slot") },
    ));
    let error = started.await.unwrap_err().to_string();
    // Either of them first
    let error = error.replace("data-1", "data-0");
    assert!(error.contains("slot data-0 panicked"), "{error}");
    let logged = logs.lines("The data server stopped error=");
    assert_eq!(logged.len(), 1, "{logged:?}");
}

/// A server whose context is cancelled before its start starts nothing, and writes nothing.
#[compio::test]
async fn test_server_start_does_nothing_in_a_cancelled_context() {
    let dir = DataDir::new("slots-cancelled-before");
    let ctx = CancellationToken::new();
    ctx.cancel();
    let mut server = DataServer::new(ctx, config(1, &dir));
    server.bootstrap().await.unwrap();
    assert_eq!(server.public_port(), None);
    assert!(!dir.0.exists());
    server.close().await.unwrap();
}

/// The bootstrap goes on while the server runs, and returns once its host cancels the context: the
/// server then only has to close.
#[compio::test]
async fn test_server_bootstrap_lasts_until_the_end_of_the_context() {
    let _ports = ports();
    let dir = DataDir::new("slots-lasts");
    let ctx = CancellationToken::new();
    let picked = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = picked.local_addr().unwrap().port();
    drop(picked);
    let mut config = config(1, &dir);
    // Served last
    config.observability.metric.bind_address = format!("127.0.0.1:{port}");
    let mut server = DataServer::new(ctx.clone(), config);
    {
        let mut serving = pin!(server.bootstrap());
        let runs = async {
            while are_free([port, port]) {
                oxia_rt::sleep(Duration::from_millis(1)).await;
            }
            oxia_rt::sleep(Duration::from_millis(200)).await;
        };
        tokio::select! {
            ended = &mut serving => panic!("it returned {ended:?}"),
            () = runs => {}
        }
        ctx.cancel();
        serving.await.unwrap();
    }
    server.close().await.unwrap();
    assert!(are_free([port, port]));
}

/// A server that never started has no port, and only its context to close. One that runs starts no
/// more, and its bootstrap only waits for its end. One that has closed doesn't start again, nor has
/// anything left to close.
#[compio::test]
async fn test_server_before_and_after_its_life() {
    let _ports = ports();
    let dir = DataDir::new("slots-idle");
    let ctx = CancellationToken::new();
    let mut server = DataServer::new(ctx.clone(), config(1, &dir));
    let ports = [server.public_port(), server.internal_port()];
    assert_eq!((ports, server.metrics_port()), ([None; 2], None));
    server.close().await.unwrap();
    assert!(ctx.is_cancelled());
    assert!(!dir.0.exists());

    let mut server = new_server(config(1, &dir));
    server.start().await.unwrap();
    let port = server.public_port();
    assert!(port.is_some());
    server.start().await.unwrap();
    assert_eq!(server.public_port(), port);
    tokio::select! {
        ended = server.bootstrap() => panic!("it returned {ended:?}"),
        () = oxia_rt::sleep(Duration::from_millis(200)) => {}
    }

    server.close().await.unwrap();
    assert_eq!((server.public_port(), server.metrics_port()), (None, None));
    server.close().await.unwrap();
    server.bootstrap().await.unwrap();
    assert_eq!(server.public_port(), None);
}

/// A start that fails has closed what it started, so the close of the server after it only has the
/// context, and doesn't say again why a slot failed.
#[compio::test]
async fn test_server_close_after_a_failed_start() {
    let _ports = ports();
    let dir = DataDir::new("slots-failed-start");
    let mut server = new_server(config(2, &dir))
        .replication_provider(|_, _| -> Rc<FakeReplicationProvider> { panic!("no data slot") });
    let error = server.bootstrap().await.unwrap_err();
    assert!(matches!(error, DataServerError::SlotFailed(_)), "{error}");
    assert_eq!(server.public_port(), None);
    server.close().await.unwrap();

    // Nothing starts for a configuration that is refused: only the close ends the context
    let ctx = CancellationToken::new();
    let mut refused = config(1, &dir);
    refused.storage.wal.dir.clone_from(&dir.0);
    let mut server = DataServer::new(ctx.clone(), refused);
    let error = server.bootstrap().await.unwrap_err();
    assert!(
        matches!(error, DataServerError::DirectoryConflict { .. }),
        "{error}"
    );
    assert!(!ctx.is_cancelled());
    server.close().await.unwrap();
    assert!(ctx.is_cancelled());
}

/// The end of the context cuts the start of a slot: here of one that waits for the document of an
/// OIDC issuer, which takes the connection and never answers.
#[compio::test]
async fn test_server_start_cancelled_while_a_slot_waits_for_an_issuer() {
    let _ports = ports();
    let dir = DataDir::new("slots-cancelled-issuer");
    cancel_while_a_slot_waits(&dir, DataServer::new).await;
}

/// So it does for a server whose initial shards lead already.
#[compio::test]
async fn test_server_start_ends_with_its_context() {
    let _ports = ports();
    let dir = DataDir::new("slots-cancelled-standalone");
    cancel_while_a_slot_waits(&dir, |ctx, config| standalone_in(ctx, config, ONE_SHARD)).await;
}

/// Cancels the context of the server that `make` makes of it and of a configuration, while its slots
/// wait for an issuer that never answers: the start ends, which is no failure of the server, and
/// frees the ports.
async fn cancel_while_a_slot_waits(
    dir: &DataDir,
    make: impl FnOnce(CancellationToken, Config) -> DataServer,
) {
    let logs = CapturedLogs::new(tracing::Level::ERROR);
    let issuer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let url = format!("https://{}", issuer.local_addr().unwrap());
    let picked = [(); 2].map(|()| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let picked = picked.map(|socket| socket.local_addr().unwrap().port());
    let mut config = config(2, dir);
    let [public, internal] = picked.map(|port| format!("127.0.0.1:{port}"));
    config.server.public.bind_address = public;
    config.server.internal.bind_address = internal;
    config.server.public.auth.provider = PROVIDER_OIDC.to_owned();
    config.server.public.auth.provider_params =
        format!(r#"{{"issuers": {{"{url}": {{"allowedAudiences": "oxia"}}}}}}"#);
    let ctx = CancellationToken::new();
    let asked = ctx.clone();
    let accepting = std::thread::spawn(move || {
        let connection = issuer.accept().unwrap();
        asked.cancel();
        (issuer, connection)
    });
    let mut server = make(ctx.clone(), config);
    let serving = async {
        server.bootstrap().await?;
        server.close().await
    };
    let cancelled = async {
        ctx.cancelled().await;
        // The issuer has 30 s to answer
        oxia_rt::sleep(Duration::from_secs(10)).await;
    };
    tokio::select! {
        ended = serving => ended.unwrap(),
        () = cancelled => panic!("the start goes on"),
    }
    assert!(are_free(picked));
    accepting.join().unwrap();
    let logged = logs.lines("The data server stopped");
    assert!(logged.is_empty(), "{logged:?}");
}

/// Whenever the context is cancelled, as the shards open, as they lead or just as the server is
/// ready, the bootstrap returns, and the close leaves nothing behind.
#[compio::test]
async fn test_server_start_cancelled_at_any_time_frees_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("slots-cancelled-during");
    let shards = InitialShards {
        count: 4,
        ..ONE_SHARD
    };
    // The public one, and that of the metrics
    let picked = [(); 2].map(|()| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let picked = picked.map(|socket| socket.local_addr().unwrap().port());
    let mut config = config(2, &dir);
    let [public, metrics] = picked.map(|port| format!("127.0.0.1:{port}"));
    config.server.public.bind_address = public;
    config.observability.metric.bind_address = metrics;
    let mut cancelled = 0;
    for delay in (0..40).map(Duration::from_millis) {
        let ctx = CancellationToken::new();
        let mut server = standalone_in(ctx.clone(), config.clone(), shards);
        let cancelling = spawn(async move {
            oxia_rt::sleep(delay).await;
            ctx.cancel();
        });
        server.bootstrap().await.unwrap();
        // They are served last
        cancelled += usize::from(server.metrics_port().is_none());
        server.close().await.unwrap();
        assert!(are_free(picked), "{delay:?}");
        cancelling.await.unwrap();
    }
    assert!(cancelled > 0);
    let server = boot(standalone(config, shards)).await;
    server.unwrap().close().await.unwrap();
}

/// A slot that fails as it starts leads none of the initial shards: the start says why the
/// slot failed, as the log does, and not that it has stopped.
///
/// The slot panics while the ctl slot waits for its answer, and wakes it as it unwinds, which
/// aborted the process with compio-executor 0.1.4: the test runs in one of its own.
#[compio::test]
async fn test_server_start_fails_when_a_slot_that_would_lead_fails() {
    let dir = DataDir::for_child("slots-lead");
    if run_alone(
        module_path!(),
        "test_server_start_fails_when_a_slot_that_would_lead_fails",
        &dir,
    ) {
        return;
    }
    let logs = CapturedLogs::new(tracing::Level::ERROR);
    let started = boot(standalone(config(1, &dir), ONE_SHARD).replication_provider(
        |_, _| -> Rc<FakeReplicationProvider> {
            // The ctl slot asks it to lead meanwhile
            std::thread::sleep(Duration::from_millis(100));
            panic!("no data slot")
        },
    ));
    let error = started.await.unwrap_err();
    assert!(matches!(error, DataServerError::SlotFailed(_)), "{error}");
    let message = error.to_string();
    assert!(message.contains("slot data-0 panicked"), "{message}");
    let logged = logs.lines("The data server stopped error=");
    assert_eq!(logged.len(), 1, "{logged:?}");
}

/// The ports serve TLS with the configuration of each, and the public one checks the
/// token of each call with the provider of its own.
#[compio::test]
async fn test_server_start_serves_tls_and_checks_the_tokens() {
    let _ports = ports();
    let dir = DataDir::new("slots-security");
    fs::create_dir_all(&dir.0).unwrap();
    let write = |name: &str, contents: String| {
        let path = dir.0.join(name);
        fs::write(&path, contents).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let key = rcgen::KeyPair::generate().unwrap();
    let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let tls = TlsOptions {
        cert_file: write("cert.pem", params.self_signed(&key).unwrap().pem()),
        key_file: write("key.pem", key.serialize_pem()),
        ..TlsOptions::default()
    };
    let mut config = config(2, &dir);
    config.server.public.tls = tls.clone();
    config.server.internal.tls = tls;
    let token = authenticate(&mut config, &dir);
    let mut server = boot(new_server(config)).await.unwrap();
    let client = TlsOptions {
        enabled: Some(true),
        insecure_skip_verify: true,
        ..TlsOptions::default()
    };
    let tls = client.try_into_client_tls_conf().unwrap();
    let (public, internal) = (
        server.public_port().unwrap(),
        server.internal_port().unwrap(),
    );
    for (port, tls, token, code) in [
        (public, &tls, Some(&token), Code::Ok),
        (public, &tls, None, Code::Unauthenticated),
        (internal, &tls, None, Code::Ok),
        (public, &None, Some(&token), Code::Unavailable),
        (internal, &None, None, Code::Unavailable),
    ] {
        let endpoint = build_endpoint(&format!("127.0.0.1:{port}"), tls.clone()).unwrap();
        let client = Client::new(endpoint.connect_lazy());
        let mut metadata = HeaderMap::new();
        if let Some(token) = token {
            metadata.insert(METADATA_AUTHORIZATION_KEY, token.parse().unwrap());
        }
        let timeout = Some(Duration::from_secs(10));
        let checked = client.invoke(HEALTH_CHECK, Bytes::new(), metadata, timeout);
        match checked.await {
            Ok(checked) => {
                assert_eq!(code, Code::Ok);
                assert_eq!(checked, health(ServingStatus::SERVING));
            }
            Err(status) => assert_eq!(status.code(), code, "{status}"),
        }
    }
    server.close().await.unwrap();
}
