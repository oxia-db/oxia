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

use std::fs;
use std::net::{Ipv4Addr, TcpListener};

use buffa::{EnumValue, Message};
use oxia_auth::METADATA_AUTHORIZATION_KEY;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::{apply, control_entry, feature_enable, put, puts, record_term};
use oxia_db::{Database, DatabaseReader, Db, TermConfig};
use oxia_error::{Code, ProtocolError};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CloseSessionResponse, CreateSessionRequest, CreateSessionResponse,
    GetRequest, KeepAliveResponse, ListRequest, ListResponse, PutRequest, RangeScanRequest,
    RangeScanResponse, ReadRequest, ReadResponse, SecondaryIndex, SessionHeartbeat, Status,
    WriteRequest, WriteResponse,
};
use oxia_proto::replication::{Feature, KeySortingType};
use oxia_rpc::client::Client;
use oxia_rt::Runtime;
use oxia_tls::TlsOptions;

use super::close::fail_ctl_slot;
use super::fixtures::{
    DataDir, READ, WRITE, are_free, assert_ready, authenticate, call, config, connect, databases,
    new_server, ports, run, start,
};
use crate::config::Config;
use crate::error::DataServerError;
use crate::{CancellationToken, DataServer, Server, StandaloneShards};

const OK: EnumValue<Status> = EnumValue::Known(Status::OK);

/// The shards of most tests: one.
const ONE_SHARD: StandaloneShards = StandaloneShards {
    count: 1,
    key_sorting: KeySortingType::HIERARCHICAL,
    notifications_enabled: true,
};

const SHARDS: StandaloneShards = StandaloneShards {
    count: 4,
    key_sorting: KeySortingType::NATURAL,
    notifications_enabled: false,
};

/// The shards lead in a new term once the server has started, on every slot,
/// and the public port says that it is ready. The server has no `MANIFEST`.
#[test]
fn test_standalone_start_leads_the_shards() {
    let _ports = ports();
    let dir = DataDir::new("slots-standalone");
    run(async |runtime| {
        for _ in 0..2 {
            let server = new_server(config(3, &dir))
                .standalone(SHARDS)
                .bootstrap()
                .await;
            let server = server.unwrap();
            assert!(server.metrics_port().is_some());
            let client = connect(server.public_port());
            assert_ready(&client).await;
            for shard in 0..4 {
                let key = format!("key-{shard}");
                let written = write(&client, shard, vec![put(&key, "value")]).await;
                assert_eq!(written.puts[0].status, OK);
                let read = ReadRequest {
                    shard: Some(shard),
                    gets: vec![GetRequest {
                        key: key.into_bytes(),
                        ..GetRequest::default()
                    }],
                    ..ReadRequest::default()
                };
                let read: ReadResponse = call(&client, READ, &[], &read).await.unwrap();
                assert_eq!(read.gets[0].status, OK);
            }
            server.close().await.unwrap();
        }
        assert!(!dir.0.join("MANIFEST").exists());
        for shard in 0..4 {
            with_db(&runtime, &dir, shard, async |db| {
                let term = db.reader().term();
                assert_eq!(term.number, 1);
                assert!(!term.config.notifications_enabled);
            })
            .await;
        }
    });
}

/// A shard that refuses to lead, here at the last term, fails the start, which
/// closes the shards that lead: the next start opens them again.
#[test]
fn test_standalone_start_fails_when_a_shard_does_not_lead() {
    let _ports = ports();
    let dir = DataDir::new("slots-standalone-lead");
    run(async |runtime| {
        with_db(&runtime, &dir, 1, async |db| {
            let config = TermConfig::default();
            record_term(db, i64::MAX, &config, 0).await.unwrap();
        })
        .await;
        let mut config = config(2, &dir);
        let started = new_server(config.clone())
            .standalone(SHARDS)
            .bootstrap()
            .await;
        let error = started.unwrap_err();
        let DataServerError::Lead { shard, source } = error else {
            panic!("{error}")
        };
        assert_eq!(shard, 1);
        let refused = ProtocolError::from_status(&source);
        assert_eq!(refused, Some(ProtocolError::InvalidTerm));

        let shards = StandaloneShards { count: 1, ..SHARDS };
        let server = new_server(config.clone())
            .standalone(shards)
            .bootstrap()
            .await;
        let server = server.unwrap();
        let port = server.public_port();
        server.close().await.unwrap();

        // One that fails once the shards lead
        config.server.public.bind_address = format!("127.0.0.1:{port}");
        let failing = invalid_authentication(config.clone());
        let started = new_server(failing).standalone(shards).bootstrap().await;
        let error = started.unwrap_err();
        assert!(matches!(error, DataServerError::Slot(_)), "{error}");
        assert!(are_free([port, port]));
        let server = new_server(config).standalone(shards).bootstrap().await;
        server.unwrap().close().await.unwrap();
    });
}

/// One that fails stops as a member of a cluster does, and says why. It stops at once, though a
/// client doesn't read its scan, which would hold up a close.
#[test]
fn test_standalone_stops_when_a_slot_fails() {
    const RANGE_SCAN: &str = "/io.oxia.proto.v1.OxiaClient/RangeScan";
    let _ports = ports();
    let dir = DataDir::new("slots-standalone-failed");
    run(async |_| {
        let ctx = CancellationToken::new();
        let server = Server::new(ctx.clone(), config(1, &dir)).standalone(ONE_SHARD);
        let server = server.bootstrap().await.unwrap();
        let ports = [server.public_port(), server.metrics_port().unwrap()];
        let client = connect(server.public_port());
        // Two of them fill the first message, and the last one the window of the client
        for key in ["a", "b", "c"] {
            write(&client, 0, vec![put(key, vec![b'v'; 1024 * 1024])]).await;
        }
        let request = RangeScanRequest {
            shard: Some(0),
            start_inclusive: b"a".to_vec(),
            end_exclusive: b"d".to_vec(),
            ..RangeScanRequest::default()
        };
        let scan = start(&client, RANGE_SCAN, &[], &[&request.encode_to_vec()]).await;
        assert!(scan.next().await.is_some());

        fail_ctl_slot(&server.slots.ctl.mailbox()).await;
        ctx.cancelled().await;
        let error = server.close().await.unwrap_err().to_string();
        assert!(error.contains("slot ctl panicked"), "{error}");
        assert!(are_free(ports));
        drop(scan);
    });
}

#[test]
fn test_standalone_secondary_index_name_validation() {
    let _ports = ports();
    let dir = DataDir::new("slots-index-name");
    run(async |_| {
        let server = new_server(config(1, &dir))
            .standalone(ONE_SHARD)
            .bootstrap()
            .await;
        let server = server.unwrap();
        let client = connect(server.public_port());
        let indexed = PutRequest {
            secondary_indexes: vec![SecondaryIndex {
                index_name: b"tenant/users".to_vec(),
                secondary_key: b"email".to_vec(),
                ..SecondaryIndex::default()
            }],
            ..put("key", "value")
        };
        let written = write(&client, 0, vec![indexed]).await;
        assert_eq!(written.puts.len(), 1);
        assert_eq!(written.puts[0].status, Status::INVALID_ARGUMENT);
        server.close().await.unwrap();
    });
}

#[test]
fn test_standalone_sequence_key_validation() {
    let _ports = ports();
    let dir = DataDir::new("slots-sequence-key");
    let sequential = |key: &str, partition: Option<&str>, delta: &[u64]| PutRequest {
        partition_key: partition.map(|key| key.as_bytes().to_vec()),
        sequence_key_delta: delta.to_vec(),
        ..put(key, "")
    };
    run(async |_| {
        let server = new_server(config(1, &dir))
            .standalone(ONE_SHARD)
            .bootstrap()
            .await;
        let server = server.unwrap();
        let client = connect(server.public_port());
        write(&client, 0, vec![sequential("a", Some("x"), &[1, 1])]).await;
        let puts = vec![
            sequential("a", Some("x"), &[1]),
            sequential("b", None, &[1]),
            put("c", "c"),
        ];
        let written = write(&client, 0, puts).await;
        let statuses: Vec<_> = written.puts.iter().map(|put| put.status).collect();
        let expected = [Status::OK, Status::INVALID_ARGUMENT, Status::OK];
        assert_eq!(statuses, expected.map(EnumValue::from));
        assert_eq!(
            written.puts[0].key.as_deref(),
            Some(&b"a-00000000000000000002-00000000000000000001"[..])
        );
        server.close().await.unwrap();
    });
}

#[test]
fn test_standalone_corrupted_committed_wal_entry() {
    let _ports = ports();
    let dir = DataDir::new("slots-corrupted");
    run(async |_| {
        let server = new_server(config(1, &dir))
            .standalone(ONE_SHARD)
            .bootstrap()
            .await;
        let server = server.unwrap();
        let client = connect(server.public_port());
        assert_eq!(
            write(&client, 0, vec![put("key", "value")]).await.puts[0].status,
            OK
        );
        server.close().await.unwrap();

        // The first byte of the first entry, after its 12-byte header
        let segment = dir.0.join("wal/default/shard-0/0.txnx");
        let mut bytes = fs::read(&segment).unwrap();
        bytes[12] ^= 0xff;
        fs::write(&segment, bytes).unwrap();

        let error = lead_error(config(1, &dir)).await;
        assert!(error.message().contains("corrupt"), "{error}");
    });
}

#[test]
fn test_new_standalone_fails_when_data_dir_is_file() {
    let _ports = ports();
    let dir = DataDir::new("slots-data-file");
    let mut config = config(1, &dir);
    config.storage.wal.dir = dir.0.join("wal");
    config.storage.database.dir = dir.0.join("db");
    fs::create_dir_all(&dir.0).unwrap();
    fs::write(&config.storage.database.dir, b"").unwrap();
    run(async |_| {
        lead_error(config).await;
    });
}

#[test]
fn test_new_standalone_fails_when_shard_has_unsupported_feature() {
    let _ports = ports();
    let dir = DataDir::new("slots-feature");
    run(async |runtime| {
        let server = new_server(config(1, &dir))
            .standalone(ONE_SHARD)
            .bootstrap()
            .await;
        server.unwrap().close().await.unwrap();
        with_db(&runtime, &dir, 0, async |db| {
            let request = feature_enable(&[Feature::FEATURE_DB_CHECKSUM]);
            let entry = control_entry(db.reader().applied_offset(), request);
            apply(db, &entry, None).await.unwrap();
        })
        .await;

        let error = lead_error(config(1, &dir)).await;
        let unsupported = ProtocolError::from_status(&error);
        assert_eq!(unsupported, Some(ProtocolError::UnsupportedFeatures));
        assert!(error.message().contains("unsupported features"), "{error}");
    });
}

/// A port, or the metrics, that can't be served fails the start, which closes
/// the shards that lead: the next one opens them again.
#[test]
fn test_new_standalone_releases_what_it_started_on_error() {
    /// What a case sets in the configuration, with the address of another server.
    type Set = fn(&mut Config, String);
    fn missing_certificate() -> TlsOptions {
        TlsOptions {
            cert_file: "/missing.crt".to_owned(),
            key_file: "/missing.key".to_owned(),
            ..TlsOptions::default()
        }
    }
    let cases: [(Set, &str); 4] = [
        (
            |config, taken| config.server.public.bind_address = taken,
            "public gRPC",
        ),
        (
            |config, taken| config.observability.metric.bind_address = taken,
            "metrics",
        ),
        (
            |config, _| config.server.public.tls = missing_certificate(),
            "No such file",
        ),
        (
            |config, _| config.observability.metric.tls = missing_certificate(),
            "No such file",
        ),
    ];
    let _ports = ports();
    let dir = DataDir::new("slots-standalone-error");
    let other = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let taken = other.local_addr().unwrap().to_string();
    run(async |_| {
        for (set, reason) in cases {
            let mut failing = config(2, &dir);
            set(&mut failing, taken.clone());
            let started = new_server(failing).standalone(ONE_SHARD).bootstrap().await;
            let error = started.unwrap_err().to_string();
            assert!(error.contains(reason), "{reason}: {error}");
            let server = new_server(config(2, &dir))
                .standalone(ONE_SHARD)
                .bootstrap()
                .await;
            server.unwrap().close().await.unwrap();
        }
    });
}

/// The public port refuses a call without a token.
#[test]
fn test_new_standalone_authenticates_public_requests() {
    let _ports = ports();
    let dir = DataDir::new("slots-standalone-authentication");
    let mut config = config(1, &dir);
    let token = authenticate(&mut config, &dir);
    run(async |_| {
        let server = new_server(config).standalone(ONE_SHARD).bootstrap().await;
        let server = server.unwrap();
        let client = connect(server.public_port());
        let request = WriteRequest {
            shard: Some(0),
            ..puts(vec![put("a", "value")])
        };
        let refused = call::<WriteResponse>(&client, WRITE, &[], &request).await;
        assert_eq!(refused.unwrap_err().code(), Code::Unauthenticated);
        let headers = [(METADATA_AUTHORIZATION_KEY, token.as_str())];
        let written: WriteResponse = call(&client, WRITE, &headers, &request).await.unwrap();
        assert_eq!(written.puts[0].status, OK);
        server.close().await.unwrap();
    });
}

/// The clients that know the service by its former name are served.
#[test]
fn test_compat_public_rpc_server() {
    let _ports = ports();
    let dir = DataDir::new("slots-compat");
    run(async |_| {
        let server = new_server(config(1, &dir))
            .standalone(ONE_SHARD)
            .bootstrap()
            .await;
        let server = server.unwrap();
        let client = &connect(server.public_port());
        for key in ["a", "b"] {
            let request = WriteRequest {
                shard: Some(0),
                ..puts(vec![put(key, "value")])
            };
            let written: WriteResponse = compat(client, "Write", &request).await;
            assert_eq!(written.puts[0].status, OK);
        }
        let request = ReadRequest {
            shard: Some(0),
            gets: vec![GetRequest {
                key: b"a".to_vec(),
                include_value: true,
                ..GetRequest::default()
            }],
            ..ReadRequest::default()
        };
        let read: ReadResponse = compat(client, "Read", &request).await;
        assert_eq!(read.gets[0].value.as_deref(), Some(&b"value"[..]));
        let request = ListRequest {
            shard: Some(0),
            start_inclusive: b"a".to_vec(),
            end_exclusive: b"c".to_vec(),
            ..ListRequest::default()
        };
        let list: ListResponse = compat(client, "List", &request).await;
        assert_eq!(list.keys, [b"a".to_vec(), b"b".to_vec()]);
        let request = RangeScanRequest {
            shard: Some(0),
            start_inclusive: b"a".to_vec(),
            end_exclusive: b"c".to_vec(),
            ..RangeScanRequest::default()
        };
        let scan: RangeScanResponse = compat(client, "RangeScan", &request).await;
        assert_eq!(scan.records.len(), 2);
        let request = CreateSessionRequest {
            shard: 0,
            session_timeout_ms: 60_000,
            ..CreateSessionRequest::default()
        };
        let created: CreateSessionResponse = compat(client, "CreateSession", &request).await;
        let heartbeat = SessionHeartbeat {
            shard: 0,
            session_id: created.session_id,
            ..SessionHeartbeat::default()
        };
        let _: KeepAliveResponse = compat(client, "KeepAlive", &heartbeat).await;
        let request = CloseSessionRequest {
            shard: 0,
            session_id: created.session_id,
            ..CloseSessionRequest::default()
        };
        let _: CloseSessionResponse = compat(client, "CloseSession", &request).await;
        server.close().await.unwrap();
    });
}

/// Calls `method` of the service of the clients under its former name.
async fn compat<Res: Message + Default>(
    client: &Client,
    method: &str,
    request: &impl Message,
) -> Res {
    let path = format!("/io.streamnative.oxia.proto.OxiaClient/{method}");
    call(client, &path, &[], request).await.unwrap()
}

async fn write(client: &Client, shard: i64, written: Vec<PutRequest>) -> WriteResponse {
    let request = WriteRequest {
        shard: Some(shard),
        ..puts(written)
    };
    call(client, WRITE, &[], &request).await.unwrap()
}

/// The status of the shard that fails the start of a server with `config`.
async fn lead_error(config: Config) -> oxia_error::Status {
    let error = new_server(config).standalone(ONE_SHARD).bootstrap().await;
    let DataServerError::Lead { shard, source } = error.unwrap_err() else {
        panic!("not a shard");
    };
    assert_eq!(shard, 0);
    source
}

fn invalid_authentication(mut config: Config) -> Config {
    config.server.public.auth.provider = "ldap".to_owned();
    config
}

/// Runs `with` on the database of `shard` in `dir`, which no server has open.
async fn with_db(runtime: &Runtime, dir: &DataDir, shard: i64, with: impl AsyncFnOnce(&mut Db)) {
    let databases = databases(runtime, dir);
    let db = databases.open(DEFAULT_NAMESPACE, shard, None).await;
    let mut db = db.unwrap();
    with(&mut db).await;
    db.close().await.unwrap();
}
