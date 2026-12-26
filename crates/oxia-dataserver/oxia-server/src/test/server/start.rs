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
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::BoxError;
use grpc_compio::server::{Slot, SlotBridge, SlotContext, Slots};
use http::HeaderMap;
use oxia_async::watch;
use oxia_auth::{METADATA_AUTHORIZATION_KEY, PROVIDER_OIDC};
use oxia_db::tests::poll_now;
use oxia_error::{Code, ProtocolError};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::replication::{KeySortingType, NewTermRequest, NewTermResponse};
use oxia_rpc::client::{Client, build_endpoint};
use oxia_rt::{FirstPanic, Runtime};
use oxia_shard::rpc::tests::FakeReplicationRpc;
use oxia_tls::TlsOptions;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

use super::fixtures::{
    DataDir, HEALTH_CHECK, NEW_TERM, READ, TestCtl, TestData, WRITE, are_free, authenticate,
    bind_instance, config, connect, coordinate, get_metrics, health, new_server, new_term_request,
    pending_slots, ports, run, run_alone, start, value,
};
use crate::config::Config;
use crate::error::DataServerError;
use crate::server::running::ServerSlots;
use crate::server::server::wait_started;
use crate::{CancellationToken, DataServer, Server, StandaloneShards};

/// A server starts bound to the instance of its `MANIFEST`: the calls of the
/// cluster reach the shards on every slot without a handshake.
#[test]
fn test_server_start_binds_the_slots_to_the_instance_of_the_manifest() {
    let _ports = ports();
    let dir = DataDir::new("slots-manifest");
    bind_instance(&dir);
    run(async |_| {
        let server = new_server(config(2, &dir)).bootstrap().await.unwrap();
        let client = connect(server.internal_port());
        for shard in [1, 2] {
            let request = NewTermRequest {
                shard,
                ..new_term_request(1)
            };
            let _: NewTermResponse = coordinate(&client, NEW_TERM, &request).await;
        }
        server.close().await.unwrap();
    });
}

/// The metrics are those of the process, on the port of the configuration, until the
/// server has closed, unless they are disabled.
#[test]
fn test_server_start_serves_the_metrics() {
    let _ports = ports();
    let dir = DataDir::new("slots-metrics");
    run(async |_| {
        let mut config = config(1, &dir);
        let server = new_server(config.clone()).bootstrap().await.unwrap();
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
        let server = new_server(config).bootstrap().await.unwrap();
        assert_eq!(server.metrics_port(), None);
        server.close().await.unwrap();
    });
}

/// A start that fails says why, and has ended what it started: its ports are
/// free, and the next start opens the same directory.
#[test]
fn test_server_start_releases_what_it_started_on_error() {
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
    run(async |_| {
        for (set, reason) in cases {
            let mut failing = config(2, &dir);
            let [public, internal] = picked.map(|port| format!("127.0.0.1:{port}"));
            failing.server.public.bind_address = public;
            failing.server.internal.bind_address = internal;
            let valid = failing.clone();
            set(&mut failing, taken.clone());
            let started = new_server(failing).bootstrap().await;
            let error = started.unwrap_err().to_string();
            assert!(error.contains(reason), "{reason}: {error}");
            assert!(are_free(picked), "{reason}");

            let started = new_server(valid).bootstrap().await;
            let server = started.unwrap();
            let served = [server.public_port(), server.internal_port()];
            assert_eq!(served, picked);
            server.close().await.unwrap();
        }
    });
}

/// Two servers never share a port, though the slots of each do, with
/// `SO_REUSEPORT`: each would get a part of the clients of the other.
#[test]
fn test_server_start_fails_on_the_port_of_another_server() {
    let _ports = ports();
    let dir = DataDir::new("slots-first");
    let other = DataDir::new("slots-second");
    run(async |_| {
        let first = new_server(config(2, &dir)).bootstrap().await.unwrap();
        for port in [first.public_port(), first.internal_port()] {
            let address = format!("127.0.0.1:{port}");
            let mut public = config(2, &other);
            public.server.public.bind_address.clone_from(&address);
            let mut internal = config(2, &other);
            internal.server.internal.bind_address = address;
            for config in [public, internal] {
                let error = new_server(config).bootstrap().await.unwrap_err();
                assert!(matches!(error, DataServerError::Bind { .. }), "{error}");
            }
        }
        first.close().await.unwrap();
    });
}

/// Nor do the two ports of one server.
#[test]
fn test_server_start_fails_with_one_address_for_both_ports() {
    let _ports = ports();
    let dir = DataDir::new("slots-one-port");
    let picked = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = picked.local_addr().unwrap().to_string();
    drop(picked);
    run(async |_| {
        let mut config = config(2, &dir);
        config.server.public.bind_address.clone_from(&address);
        config.server.internal.bind_address = address;
        let error = new_server(config)
            .bootstrap()
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("two servers listen on port"), "{error}");
    });
}

/// It writes nothing, the `MANIFEST` included, and starts no slot.
#[test]
fn test_server_start_rejects_same_wal_and_data_dir() {
    let dir = DataDir::new("slots-same-dir");
    let mut config = config(1, &dir);
    config.storage.wal.dir.clone_from(&dir.0);
    run(async |_| {
        let rpc = |_: Box<dyn Fn() -> String>| -> Rc<FakeReplicationRpc> {
            unreachable!("the configuration is refused")
        };
        let started = new_server(config.clone()).rpc(rpc).bootstrap().await;
        let shards = StandaloneShards {
            count: 1,
            key_sorting: KeySortingType::HIERARCHICAL,
            notifications_enabled: true,
        };
        let standalone = new_server(config).standalone(shards).bootstrap().await;
        for started in [started.map(drop), standalone.map(drop)] {
            let error = started.unwrap_err();
            assert!(matches!(error, DataServerError::SameDir { .. }), "{error}");
            assert!(error.to_string().contains("are the same directory"));
        }
        assert!(!dir.0.exists());
    });
}

/// The database goes in `./data/db`, as Go's `New` puts it.
#[test]
fn test_server_start_fills_the_defaults() {
    let dir = DataDir::for_child("slots-defaults");
    if run_alone(module_path!(), "test_server_start_fills_the_defaults", &dir) {
        return;
    }
    let mut config = Config::default();
    config.server.cores = 1;
    config.server.public.bind_address = "127.0.0.1:0".to_owned();
    config.server.internal.bind_address = "127.0.0.1:0".to_owned();
    config.observability.metric.bind_address = "127.0.0.1:0".to_owned();
    run(async |_| {
        let server = new_server(config).bootstrap().await.unwrap();
        server.close().await.unwrap();
    });
    assert!(Path::new("data/db/MANIFEST").exists());
}

/// The public port checks the authority of a call as the configuration says, and by
/// default: before any assignments, the check refuses every call that names its
/// shard. A `Read` whose message doesn't decode is refused for that first, as Go
/// refuses it.
#[test]
fn test_server_start_checks_the_authority_as_its_options_say() {
    let _ports = ports();
    let dir = DataDir::new("slots-authority");
    run(async |_| {
        for (validation, refused) in [
            (None, ProtocolError::NotInitialized),
            (Some(false), ProtocolError::NodeIsNotLeader),
        ] {
            let mut config = config(1, &dir);
            config.feature_flags.authority_validation = validation;
            let server = new_server(config).bootstrap().await.unwrap();
            let client = connect(server.public_port());
            let read = start(&client, READ, &[], &[b"\x08\x05"]).await;
            let error = ProtocolError::from_status(&read.end().await.unwrap_err());
            assert_eq!(error, Some(refused), "{validation:?}");
            let undecoded = start(&client, READ, &[], &[b"\xff"]).await;
            let status = undecoded.end().await.unwrap_err();
            assert_eq!(status.code(), Code::Internal, "{validation:?}: {status}");
            server.close().await.unwrap();
        }
    });
}

/// As Go, the public port checks the shard that a call names before its
/// authority, for the calls whose shard is optional and for `WriteStream`, which
/// names it in its headers; and the authority first for the others.
#[test]
fn test_server_start_checks_the_shard_before_the_authority() {
    const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
    const CREATE_SESSION: &str = "/io.oxia.proto.v1.OxiaClient/CreateSession";
    let _ports = ports();
    let dir = DataDir::new("slots-shard-first");
    run(async |_| {
        let server = new_server(config(1, &dir)).bootstrap().await.unwrap();
        let client = connect(server.public_port());
        let named = [("shard-id", "5"), ("namespace", "default")];
        let not_initialized = Some(ProtocolError::NotInitialized);
        for (path, fields, messages, code, error) in [
            (WRITE, &[][..], &[&b""[..]][..], Code::InvalidArgument, None),
            (READ, &[], &[b""], Code::InvalidArgument, None),
            (WRITE_STREAM, &[], &[], Code::Unknown, None),
            (WRITE_STREAM, &named[..1], &[], Code::Unknown, None),
            (
                WRITE,
                &[],
                &[b"\x08\x05"],
                Code::Unavailable,
                not_initialized,
            ),
            (
                READ,
                &[],
                &[b"\x08\x05"],
                Code::Unavailable,
                not_initialized,
            ),
            (
                WRITE_STREAM,
                &named,
                &[],
                Code::Unavailable,
                not_initialized,
            ),
            (
                CREATE_SESSION,
                &[],
                &[b""],
                Code::Unavailable,
                not_initialized,
            ),
        ] {
            let answer = start(&client, path, fields, messages).await;
            let status = answer.end().await.unwrap_err();
            assert_eq!(status.code(), code, "{path} {fields:?}: {status}");
            if error.is_some() {
                assert_eq!(ProtocolError::from_status(&status), error, "{path}");
            }
        }
        server.close().await.unwrap();
    });
}

#[test]
fn test_server_start_fails_without_its_manifest() {
    let dir = DataDir::new("slots-file");
    fs::create_dir_all(&dir.0).unwrap();
    let file = dir.0.join("file");
    fs::write(&file, b"").unwrap();
    let mut config = config(1, &dir);
    config.storage.database.dir = file.join("db");
    run(async |_| {
        let error = new_server(config).bootstrap().await.unwrap_err();
        assert!(matches!(error, DataServerError::Ctl(_)), "{error}");
    });
}

/// The start fails with an error wherever the process may open no more files, a
/// slot's included, and starts once it may open enough. It runs in a process of
/// its own, whose limit of files it lowers.
#[test]
fn test_server_start_fails_without_files_to_open() {
    let dir = DataDir::for_child("slots-files");
    if run_alone(
        module_path!(),
        "test_server_start_fails_without_files_to_open",
        &dir,
    ) {
        return;
    }
    run(async |_| {
        let limit = getrlimit(Resource::Nofile);
        let current = Some(256);
        setrlimit(Resource::Nofile, Rlimit { current, ..limit }).unwrap();
        let mut held: Vec<_> = iter::from_fn(|| File::open("/dev/null").ok()).collect();
        let mut failed_slots = 0;
        let server = loop {
            match new_server(config(1, &dir)).bootstrap().await {
                Ok(server) => break server,
                Err(DataServerError::Slot(_)) => failed_slots += 1,
                Err(_) => {}
            }
            held.pop().expect("the server starts with 256 files");
        };
        assert!(failed_slots > 0);
        server.close().await.unwrap();
    });
}

/// The start fails when a slot panics as it starts, once the slots that
/// started have ended.
#[test]
fn test_server_start_fails_when_a_slot_panics() {
    let _ports = ports();
    let dir = DataDir::new("slots-panic");
    run(async |_| {
        let config = config(2, &dir);
        let started = new_server(config)
            .rpc(|_| -> Rc<FakeReplicationRpc> { panic!("the calls of a slot") })
            .bootstrap();
        let error = started.await.unwrap_err().to_string();
        // Either of them first
        let error = error.replace("data-1", "data-0");
        assert!(error.contains("slot data-0 panicked"), "{error}");
    });
}

/// So does a task of a slot that panics while a slot still starts, which the start doesn't wait
/// for: here neither slot is ever ready.
#[test]
fn test_server_start_fails_when_a_task_panics() {
    run(async |_| {
        let (data, ctl) = pending_slots(());
        let (ctx, panicked) = (CancellationToken::new(), FirstPanic::default());
        let runtime = Runtime::new(ctx.clone(), Arc::clone(&panicked));
        {
            let mut started = pin!(wait_started(&ctx, &data, &ctl, None));
            assert!(poll_now(started.as_mut()).is_pending());
            runtime.spawn(async { panic!("a task") }).detach();
            let error = started.await.unwrap_err();
            assert!(matches!(error, DataServerError::Cancelled), "{error}");
        }
        let slots = ServerSlots {
            data,
            ctl,
            panicked,
        };
        let error = slots.close().await.unwrap_err().to_string();
        assert!(error.ends_with(" panicked: a task"), "{error}");
    });
}

/// A server whose context is cancelled before its start starts nothing, and writes nothing.
#[test]
fn test_server_start_does_nothing_in_a_cancelled_context() {
    let dir = DataDir::new("slots-cancelled-before");
    run(async |_| {
        let ctx = CancellationToken::new();
        ctx.cancel();
        let started = Server::new(ctx, config(1, &dir)).bootstrap().await;
        let error = started.unwrap_err();
        assert!(matches!(error, DataServerError::Cancelled), "{error}");
        assert!(!dir.0.exists());
    });
}

/// A start ends with its context, though its slots would never be ready.
#[test]
fn test_server_start_ends_with_its_context() {
    run(async |_| {
        let (data, ctl) = pending_slots(());
        let ctx = CancellationToken::new();
        {
            let mut started = pin!(wait_started(&ctx, &data, &ctl, None));
            assert!(poll_now(started.as_mut()).is_pending());
            ctx.cancel();
            let error = started.await.unwrap_err();
            assert!(matches!(error, DataServerError::Cancelled), "{error}");
        }
        let slots = ServerSlots {
            data,
            ctl,
            panicked: FirstPanic::default(),
        };
        slots.close().await.unwrap();
    });
}

/// The end of the context cuts the start of a slot too: here of one that waits for the document of
/// an OIDC issuer, which takes the connection and never answers.
#[test]
fn test_server_start_cancelled_while_a_slot_waits_for_an_issuer() {
    let _ports = ports();
    let dir = DataDir::new("slots-cancelled-issuer");
    let issuer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let url = format!("https://{}", issuer.local_addr().unwrap());
    let picked = [(); 2].map(|()| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let picked = picked.map(|socket| socket.local_addr().unwrap().port());
    let mut config = config(2, &dir);
    let [public, internal] = picked.map(|port| format!("127.0.0.1:{port}"));
    config.server.public.bind_address = public;
    config.server.internal.bind_address = internal;
    config.server.public.auth.provider = PROVIDER_OIDC.to_owned();
    config.server.public.auth.provider_params =
        format!(r#"{{"issuers": {{"{url}": {{"allowedAudiences": "oxia"}}}}}}"#);
    run(async |_| {
        let ctx = CancellationToken::new();
        let asked = ctx.clone();
        let accepting = std::thread::spawn(move || {
            let connection = issuer.accept().unwrap();
            asked.cancel();
            (issuer, connection)
        });
        let started = Server::new(ctx.clone(), config).bootstrap();
        let cancelled = async {
            ctx.cancelled().await;
            // The issuer has 30 s to answer
            oxia_rt::sleep(Duration::from_secs(10)).await;
        };
        let error = tokio::select! {
            started = started => started.unwrap_err(),
            () = cancelled => panic!("the start goes on"),
        };
        assert!(matches!(error, DataServerError::Cancelled), "{error}");
        assert!(are_free(picked));
        accepting.join().unwrap();
    });
}

/// Whenever the context is cancelled, as the shards open, as they lead or just as the server is
/// ready, the start gives a server or says that it was cancelled, and leaves nothing behind.
#[test]
fn test_server_start_cancelled_at_any_time_frees_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("slots-cancelled-during");
    let shards = StandaloneShards {
        count: 4,
        key_sorting: KeySortingType::HIERARCHICAL,
        notifications_enabled: true,
    };
    let picked = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = picked.local_addr().unwrap().port();
    drop(picked);
    run(async |runtime| {
        let mut config = config(2, &dir);
        config.server.public.bind_address = format!("127.0.0.1:{port}");
        let mut cancelled = 0;
        for delay in (0..40).map(Duration::from_millis) {
            let ctx = CancellationToken::new();
            let server = Server::new(ctx.clone(), config.clone()).standalone(shards);
            let cancelling = runtime.spawn(async move {
                oxia_rt::sleep(delay).await;
                ctx.cancel();
            });
            match server.bootstrap().await {
                Ok(server) => server.close().await.unwrap(),
                Err(DataServerError::Cancelled) => cancelled += 1,
                Err(error) => panic!("{delay:?}: {error}"),
            }
            assert!(are_free([port, port]), "{delay:?}");
            cancelling.await;
        }
        assert!(cancelled > 0);
        let server = new_server(config).standalone(shards).bootstrap().await;
        server.unwrap().close().await.unwrap();
    });
}

/// A slot that fails as it starts leads no shard of a standalone server: the start says why the
/// slot failed, and not that it has stopped.
#[test]
fn test_server_start_fails_when_a_slot_that_would_lead_fails() {
    run(async |_| {
        let bridge = SlotBridge::<TestCtl, TestData>::new();
        let data = Slots::new("data", 1)
            .mailbox(|_: SlotContext| Err::<TestData, BoxError>("no data slot".into()))
            .bridge(&bridge)
            .serve();
        let ctl = Slot::new("ctl")
            .mailbox(|_: SlotContext| TestCtl::new(CancellationToken::new(), 1, None, watch().0))
            .bridge(&bridge)
            .serve();
        let shards = StandaloneShards {
            count: 1,
            key_sorting: KeySortingType::HIERARCHICAL,
            notifications_enabled: true,
        };
        let started = wait_started(&CancellationToken::new(), &data, &ctl, Some(shards)).await;
        let error = started.unwrap_err();
        assert!(matches!(error, DataServerError::Slot(_)), "{error}");
        assert!(error.to_string().contains("no data slot"), "{error}");
        let ended = data.await.unwrap_err();
        assert_eq!(ended.to_string(), error.to_string());
        ctl.shutdown();
        ctl.await.unwrap();
    });
}

/// The ports serve TLS with the configuration of each, and the public one checks the
/// token of each call with the provider of its own.
#[test]
fn test_server_start_serves_tls_and_checks_the_tokens() {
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
    run(async |_| {
        let server = new_server(config).bootstrap().await.unwrap();
        let client = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let tls = client.try_into_client_tls_conf().unwrap();
        let (public, internal) = (server.public_port(), server.internal_port());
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
    });
}
