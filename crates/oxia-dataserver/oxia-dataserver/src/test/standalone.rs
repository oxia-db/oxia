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
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use buffa::{EnumValue, Message, MessageView};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use oxia_auth::{AuthOptions, METADATA_AUTHORIZATION_KEY, PROVIDER_OIDC, TOKEN_PREFIX};
use oxia_config::DEFAULT_NAMESPACE;
use oxia_error::ProtocolError;
use oxia_error::{Code, Status};
use oxia_key::compare::Encoder;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CreateSessionRequest, CreateSessionResponse, GetRequest, ListRequest,
    ListResponse, PutRequest, RangeScanRequest, RangeScanResponse, ReadRequest, ReadResponse,
    SecondaryIndex, SessionHeartbeat, Status as PbStatus, WriteRequest, WriteResponse,
};
use oxia_proto::proto::{ControlRequest, ControlRequestView, FeatureEnableRequest};
use oxia_rpc::client_pool::ClientPool;
use oxia_rpc::grpc::{METADATA_NAMESPACE, METADATA_SHARD_ID};
use oxia_rpc::grpcmetrics::RpcType;
use oxia_rt::Runtime;
use oxia_tls::TlsOptions;
use roble::FileFs;

use super::*;
use oxia_db::kvstore::{self, StoreEnv};
use oxia_db::tests::OnDisk;
use oxia_db::{Db, NoOpCallback, TermOptions};
use oxia_wal::codec::Codec;

const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";
const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";
const READINESS: &str = "oxia-readiness";

#[test]
fn test_standalone_secondary_index_name_validation() {
    let dir = TestDir::new("index-name");
    let standalone = Standalone::try_new(dir.config()).unwrap();
    let response = write(
        standalone.public_port(),
        0,
        vec![PutRequest {
            key: b"key".to_vec(),
            value: b"value".to_vec(),
            secondary_indexes: vec![SecondaryIndex {
                index_name: b"tenant/users".to_vec(),
                secondary_key: b"email".to_vec(),
                ..SecondaryIndex::default()
            }],
            ..PutRequest::default()
        }],
    )
    .unwrap();
    assert_eq!(response.puts.len(), 1);
    assert_eq!(
        response.puts[0].status,
        EnumValue::from(PbStatus::INVALID_ARGUMENT)
    );
    standalone.close().unwrap();
}

#[test]
fn test_standalone_sequence_key_validation() {
    let dir = TestDir::new("sequence-key");
    let standalone = Standalone::try_new(dir.config()).unwrap();
    let port = standalone.public_port();
    let sequential = |key: &str, partition: Option<&str>, delta: &[u64]| PutRequest {
        key: key.as_bytes().to_vec(),
        partition_key: partition.map(|key| key.as_bytes().to_vec()),
        sequence_key_delta: delta.to_vec(),
        ..PutRequest::default()
    };

    write(port, 0, vec![sequential("a", Some("x"), &[1, 1])]).unwrap();
    let response = write(
        port,
        0,
        vec![
            sequential("a", Some("x"), &[1]),
            sequential("b", None, &[1]),
            PutRequest {
                key: b"c".to_vec(),
                value: b"c".to_vec(),
                ..PutRequest::default()
            },
        ],
    )
    .unwrap();
    let statuses: Vec<_> = response.puts.iter().map(|put| put.status).collect();
    let expected = [PbStatus::OK, PbStatus::INVALID_ARGUMENT, PbStatus::OK].map(EnumValue::from);
    assert_eq!(statuses, expected);
    assert_eq!(
        response.puts[0].key.as_deref(),
        Some(&b"a-00000000000000000002-00000000000000000001"[..])
    );
    standalone.close().unwrap();
}

#[test]
fn test_standalone_rejects_same_wal_and_data_dir() {
    let dir = TestDir::new("same-dirs");
    let same = dir.0.join("data");
    let mut config = dir.config();
    config.data_server_options.storage.wal.dir.clone_from(&same);
    config
        .data_server_options
        .storage
        .database
        .dir
        .clone_from(&same);

    let error = Standalone::try_new(config).unwrap_err();
    assert!(
        error.to_string().contains("are the same directory"),
        "{error}"
    );
    assert!(!same.exists());
}

#[test]
fn test_standalone_corrupted_committed_wal_entry() {
    let dir = TestDir::new("corrupted");
    let standalone = Standalone::try_new(dir.config()).unwrap();
    let response = write(standalone.public_port(), 0, vec![put("key")]).unwrap();
    assert_eq!(response.puts[0].status, EnumValue::from(PbStatus::OK));
    standalone.close().unwrap();

    let codec = Codec::LATEST;
    let segment = dir.0.join("wal/default/shard-0/0");
    let segment = PathBuf::from(format!("{}{}", segment.display(), codec.txn_extension()));
    let mut bytes = fs::read(&segment).unwrap();
    let payload = usize::try_from(codec.header_size()).unwrap();
    bytes[payload] ^= 0xff;
    fs::write(&segment, bytes).unwrap();

    let error = Standalone::try_new(dir.config()).unwrap_err();
    let StartError::Lead { shard: 0, source } = &error else {
        panic!("{error:?}");
    };
    assert!(source.message().contains("data corrupted"), "{error}");
}

#[test]
fn test_new_standalone_releases_what_it_started_on_error() {
    let dir = TestDir::new("release");
    let public = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let public_address = public.local_addr().unwrap().to_string();
    let mut config = dir.config();
    config.data_server_options.server.public.bind_address = public_address.clone();
    config.data_server_options.server.cores = 2;

    let error = Standalone::try_new(config.clone()).unwrap_err();
    assert!(error.to_string().contains(&public_address), "{error}");
    config.data_server_options.server.public.bind_address = "127.0.0.1:0".to_owned();
    let standalone = Standalone::try_new(config).unwrap();
    standalone.close().unwrap();
}

#[test]
fn test_new_standalone_fails_when_data_dir_is_file() {
    let dir = TestDir::new("data-file");
    let config = dir.config();
    fs::create_dir_all(&dir.0).unwrap();
    fs::write(&config.data_server_options.storage.database.dir, b"").unwrap();

    let error = Standalone::try_new(config).unwrap_err();
    assert!(
        matches!(error, StartError::Lead { shard: 0, .. }),
        "{error:?}"
    );
}

#[test]
fn test_new_standalone_fails_when_shard_has_unsupported_feature() {
    let dir = TestDir::new("feature");
    let config = dir.config();
    Standalone::try_new(config.clone())
        .unwrap()
        .close()
        .unwrap();
    with_db(&config, async |db| {
        let offset = db.read_commit_offset().await.unwrap();
        let request = ControlRequest {
            value: FeatureEnableRequest {
                features: vec![Feature::FEATURE_DB_CHECKSUM.into()],
                ..FeatureEnableRequest::default()
            }
            .into(),
            ..ControlRequest::default()
        }
        .encode_to_vec();
        let request = ControlRequestView::decode_view(&request).unwrap();
        db.process_control_request(request, offset, 0, &mut NoOpCallback)
            .await
            .unwrap();
    });

    let error = Standalone::try_new(config).unwrap_err();
    let StartError::Lead { shard: 0, source } = &error else {
        panic!("{error:?}");
    };
    assert_eq!(
        source.code(),
        status(ProtocolError::UnsupportedFeatures).code()
    );
    assert!(source.message().contains("unsupported features"), "{error}");
}

#[test]
fn test_new_standalone_fails_when_shard_is_at_last_term() {
    let dir = TestDir::new("last-term");
    let config = dir.config();
    with_db(&config, async |db| {
        db.update_term(i64::MAX, &TermOptions::default(), 0)
            .await
            .unwrap();
    });

    let error = Standalone::try_new(config).unwrap_err();
    let StartError::Lead { shard: 0, source } = &error else {
        panic!("{error:?}");
    };
    assert_eq!(*source, status(ProtocolError::InvalidTerm));
}

#[test]
fn test_new_standalone_closes_the_shards_that_led_when_one_fails() {
    let dir = TestDir::new("one-fails");
    let mut config = dir.config();
    config.num_shards = 2;
    config.data_server_options.server.cores = 2;
    with_shard_db(&config, 1, async |db| {
        db.update_term(i64::MAX, &TermOptions::default(), 0)
            .await
            .unwrap();
    });

    let error = Standalone::try_new(config.clone()).unwrap_err();
    assert!(
        matches!(error, StartError::Lead { shard: 1, .. }),
        "{error:?}"
    );
    config.num_shards = 1;
    let standalone = Standalone::try_new(config).unwrap();
    let response = write(standalone.public_port(), 0, vec![put("key")]).unwrap();
    assert_eq!(response.puts[0].status, EnumValue::from(PbStatus::OK));
    standalone.close().unwrap();
}

#[test]
fn test_new_standalone_fails_when_tls_cert_is_missing() {
    let dir = TestDir::new("tls");
    let missing = dir.0.join("missing");
    let tls = TlsOptions {
        cert_file: format!("{}.crt", missing.display()),
        key_file: format!("{}.key", missing.display()),
        ..TlsOptions::default()
    };
    let public = |config: &mut StandaloneConfig| {
        config.data_server_options.server.public.tls = tls.clone();
    };
    let metrics = |config: &mut StandaloneConfig| {
        let metric = &mut config.data_server_options.observability.metric;
        metric.enabled = Some(true);
        metric.bind_address = "127.0.0.1:0".to_owned();
        metric.tls = tls.clone();
    };
    let configures: [&dyn Fn(&mut StandaloneConfig); 2] = [&public, &metrics];
    for configure in configures {
        let mut config = dir.config();
        configure(&mut config);
        let error = Standalone::try_new(config).unwrap_err();
        assert!(error.to_string().contains("No such file"), "{error}");

        let standalone = Standalone::try_new(dir.config()).unwrap();
        standalone.close().unwrap();
    }
}

#[test]
fn test_new_standalone_authenticates_public_requests() {
    let dir = TestDir::new("authentication");
    fs::create_dir_all(&dir.0).unwrap();
    let issuer = "https://issuer.example.com";
    let signing = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let key_file = dir.0.join("token-key.pem");
    fs::write(&key_file, signing.public_key_pem()).unwrap();
    let params = serde_json::json!({
        "issuers": {issuer: {"allowedAudiences": "oxia", "staticKeyFile": key_file}},
    });
    let mut config = dir.config();
    config.data_server_options.server.public.auth = AuthOptions {
        provider: PROVIDER_OIDC.to_owned(),
        provider_params: params.to_string(),
        ..AuthOptions::default()
    };
    let standalone = Standalone::try_new(config).unwrap();
    let port = standalone.public_port();
    let request = WriteRequest {
        shard: Some(0),
        puts: vec![put("a")],
        ..WriteRequest::default()
    }
    .encode_to_vec();

    let status = write_call(port, 0, &request, HeaderMap::new()).unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated, "{status:?}");

    let expiry = SystemTime::now() + Duration::from_secs(3600);
    let expiry = expiry.duration_since(UNIX_EPOCH).unwrap().as_secs();
    let claims = serde_json::json!({"iss": issuer, "aud": "oxia", "sub": "user", "exp": expiry});
    let key = jsonwebtoken::EncodingKey::from_ed_pem(signing.serialize_pem().as_bytes()).unwrap();
    let header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
    let token = jsonwebtoken::encode(&header, &claims, &key).unwrap();
    let mut metadata = HeaderMap::new();
    let value = format!("{TOKEN_PREFIX}{token}").parse().unwrap();
    metadata.insert(METADATA_AUTHORIZATION_KEY, value);
    let response = write_call(port, 0, &request, metadata).unwrap();
    let response = WriteResponse::decode_from_slice(&response).unwrap();
    assert_eq!(response.puts[0].status, EnumValue::from(PbStatus::OK));
    standalone.close().unwrap();
}

#[test]
fn test_new_standalone_fails_when_metrics_port_is_in_use() {
    let dir = TestDir::new("metrics-port");
    let metrics = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let metrics_address = metrics.local_addr().unwrap().to_string();
    let mut config = dir.config();
    let metric = &mut config.data_server_options.observability.metric;
    metric.enabled = Some(true);
    metric.bind_address.clone_from(&metrics_address);

    let error = Standalone::try_new(config.clone()).unwrap_err();
    assert!(error.to_string().contains(&metrics_address), "{error}");
    config.data_server_options.observability.metric.enabled = Some(false);
    let standalone = Standalone::try_new(config).unwrap();
    standalone.close().unwrap();
}

#[test]
fn test_public_health_check() {
    let dir = TestDir::new("health");
    let standalone = Standalone::try_new(dir.config()).unwrap();
    let request = HealthCheckRequest {
        service: READINESS.to_owned(),
        ..HealthCheckRequest::default()
    }
    .encode_to_vec();

    let response = call(
        standalone.public_port(),
        HEALTH_CHECK,
        &request,
        HeaderMap::new(),
    );
    let response = HealthCheckResponse::decode_from_slice(&response.unwrap()).unwrap();
    assert_eq!(response.status, EnumValue::from(ServingStatus::SERVING));
    assert_eq!(
        standalone.service_addr(),
        format!("localhost:{}", standalone.public_port())
    );
    standalone.close().unwrap();
}

#[test]
fn test_standalone_leads_every_shard_on_every_core() {
    let dir = TestDir::new("shards");
    let mut config = dir.config();
    config.num_shards = 4;
    config.key_sorting = KeySortingType::NATURAL;
    config.notifications_enabled = false;
    config.data_server_options.server.cores = 3;
    for _ in 0..2 {
        let standalone = Standalone::try_new(config.clone()).unwrap();
        let port = standalone.public_port();
        for shard in 0..4 {
            let key = format!("key-{shard}");
            let response = write(port, shard, vec![put(&key)]).unwrap();
            assert_eq!(response.puts[0].status, EnumValue::from(PbStatus::OK));
            let request = ReadRequest {
                shard: Some(shard),
                gets: vec![GetRequest {
                    key: key.into_bytes(),
                    include_value: true,
                    ..GetRequest::default()
                }],
                ..ReadRequest::default()
            }
            .encode_to_vec();
            let response = call(port, READ, &request, HeaderMap::new()).unwrap();
            let response = ReadResponse::decode_from_slice(&response).unwrap();
            assert_eq!(response.gets[0].status, EnumValue::from(PbStatus::OK));
        }
        standalone.close().unwrap();
    }
    assert!(!dir.0.join("db/MANIFEST").exists());
    with_db(&config, async |db| {
        let (term, options) = db.read_term().await.unwrap();
        assert_eq!(term, 1);
        assert!(!options.notifications_enabled);
    });
}

#[test]
fn test_compat_public_rpc_server() {
    let dir = TestDir::new("compat");
    let standalone = Standalone::try_new(dir.config()).unwrap();
    let port = standalone.public_port();
    let compat = |method: &str, request: &[u8]| {
        let path = format!("/io.streamnative.oxia.proto.OxiaClient/{method}");
        call(port, &path, request, HeaderMap::new()).unwrap()
    };

    for key in ["a", "b"] {
        let request = WriteRequest {
            shard: Some(0),
            puts: vec![put(key)],
            ..WriteRequest::default()
        };
        let response = compat("Write", &request.encode_to_vec());
        let response = WriteResponse::decode_from_slice(&response).unwrap();
        assert_eq!(response.puts[0].status, EnumValue::from(PbStatus::OK));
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
    let response = compat("Read", &request.encode_to_vec());
    let response = ReadResponse::decode_from_slice(&response).unwrap();
    assert_eq!(response.gets[0].value.as_deref(), Some(&b"value"[..]));

    let request = ListRequest {
        shard: Some(0),
        start_inclusive: b"a".to_vec(),
        end_exclusive: b"c".to_vec(),
        ..ListRequest::default()
    };
    let response = compat("List", &request.encode_to_vec());
    let response = ListResponse::decode_from_slice(&response).unwrap();
    assert_eq!(response.keys, [b"a".to_vec(), b"b".to_vec()]);

    let request = RangeScanRequest {
        shard: Some(0),
        start_inclusive: b"a".to_vec(),
        end_exclusive: b"c".to_vec(),
        ..RangeScanRequest::default()
    };
    let response = compat("RangeScan", &request.encode_to_vec());
    let response = RangeScanResponse::decode_from_slice(&response).unwrap();
    assert_eq!(response.records.len(), 2);

    let request = CreateSessionRequest {
        shard: 0,
        session_timeout_ms: 5_000,
        ..CreateSessionRequest::default()
    };
    let response = compat("CreateSession", &request.encode_to_vec());
    let session_id = CreateSessionResponse::decode_from_slice(&response)
        .unwrap()
        .session_id;
    let heartbeat = SessionHeartbeat {
        shard: 0,
        session_id,
        ..SessionHeartbeat::default()
    };
    compat("KeepAlive", &heartbeat.encode_to_vec());
    let request = CloseSessionRequest {
        shard: 0,
        session_id,
        ..CloseSessionRequest::default()
    };
    compat("CloseSession", &request.encode_to_vec());
    standalone.close().unwrap();
}

/// The unary `Write` is left only to the former name of `OxiaClient`: under
/// the current one, a call gets `Unimplemented`, as grpc-go answers a method
/// that the service doesn't have.
#[test]
fn test_public_rpc_server_write_is_unimplemented() {
    let dir = TestDir::new("unary-write");
    let standalone = Standalone::try_new(dir.config()).unwrap();
    let request = WriteRequest {
        shard: Some(0),
        puts: vec![put("a")],
        ..WriteRequest::default()
    }
    .encode_to_vec();

    let path = "/io.oxia.proto.v1.OxiaClient/Write";
    let status = call(standalone.public_port(), path, &request, HeaderMap::new()).unwrap_err();
    assert_eq!(
        status,
        Status::new(
            Code::Unimplemented,
            "unknown method Write for service io.oxia.proto.v1.OxiaClient"
        )
    );
    standalone.close().unwrap();
}
#[test]
fn test_standalone_config_default() {
    let config = StandaloneConfig::default();
    assert_eq!(config.num_shards, 1);
    assert!(config.notifications_enabled);
    assert_eq!(config.key_sorting, KeySortingType::HIERARCHICAL);

    let dir = TestDir::new("no-shards");
    let mut config = dir.config();
    config.num_shards = 0;
    let standalone = Standalone::try_new(config).unwrap();
    let response = write(standalone.public_port(), 0, vec![put("key")]).unwrap();
    assert_eq!(response.puts[0].status, EnumValue::from(PbStatus::OK));
    standalone.close().unwrap();
}

fn put(key: &str) -> PutRequest {
    PutRequest {
        key: key.as_bytes().to_vec(),
        value: b"value".to_vec(),
        ..PutRequest::default()
    }
}

fn status(error: ProtocolError) -> Status {
    error.into()
}

fn write(port: u16, shard: i64, puts: Vec<PutRequest>) -> Result<WriteResponse, Status> {
    let request = WriteRequest {
        shard: Some(shard),
        puts,
        ..WriteRequest::default()
    }
    .encode_to_vec();
    let response = write_call(port, shard, &request, HeaderMap::new())?;
    Ok(WriteResponse::decode_from_slice(&response).unwrap())
}

/// Sends `request` on a write stream of `shard`, as a client writes, and
/// returns its response.
fn write_call(
    port: u16,
    shard: i64,
    request: &[u8],
    mut metadata: HeaderMap,
) -> Result<Bytes, Status> {
    metadata.insert(METADATA_SHARD_ID, HeaderValue::from(shard));
    metadata.insert(
        METADATA_NAMESPACE,
        HeaderValue::from_static(DEFAULT_NAMESPACE),
    );
    let request = Bytes::copy_from_slice(request);
    Runtime::block_on_compio(|runtime| async move {
        let pool = ClientPool::new(&runtime, None, None);
        let connection = pool.health_rpc(&format!("127.0.0.1:{port}")).unwrap();
        let timeout = Some(Duration::from_secs(10));
        let response = async {
            let stream = connection
                .new_stream(WRITE_STREAM, RpcType::BidiStream, metadata, timeout)
                .await?;
            stream.send_msg(request).await?;
            let response = stream.recv_msg().await?;
            Ok(response.expect("a response"))
        }
        .await;
        pool.close();
        response
    })
    .unwrap()
}

fn call(port: u16, method: &str, request: &[u8], metadata: HeaderMap) -> Result<Bytes, Status> {
    let request = Bytes::copy_from_slice(request);
    Runtime::block_on_compio(|runtime| async move {
        let pool = ClientPool::new(&runtime, None, None);
        let connection = pool.health_rpc(&format!("127.0.0.1:{port}")).unwrap();
        let timeout = Some(Duration::from_secs(10));
        let response = connection.invoke(method, request, metadata, timeout).await;
        pool.close();
        response
    })
    .unwrap()
}

fn with_db(config: &StandaloneConfig, run: impl AsyncFnOnce(&Db<FileFs>)) {
    with_shard_db(config, 0, run);
}

fn with_shard_db(config: &StandaloneConfig, shard: i64, run: impl AsyncFnOnce(&Db<FileFs>)) {
    let dir = config.data_server_options.storage.database.dir.clone();
    Runtime::block_on_compio(|runtime| async move {
        let factory = kvstore::Factory::new(
            StoreEnv::new(FileFs, runtime.clone()),
            kvstore::FactoryOptions {
                data_dir: dir,
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        );
        let db = Db::open(
            &factory,
            DEFAULT_NAMESPACE,
            shard,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap();
        run(&db).await;
        db.close().await.unwrap();
    })
    .unwrap();
}

struct TestDir(PathBuf, OnDisk);

impl TestDir {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("oxia-standalone-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        TestDir(dir, OnDisk::new())
    }

    fn config(&self) -> StandaloneConfig {
        let mut options = Options::default();
        options.server.public.bind_address = "127.0.0.1:0".to_owned();
        options.observability.metric.enabled = Some(false);
        options.storage.database.dir = self.0.join("db");
        options.storage.wal.dir = self.0.join("wal");
        StandaloneConfig {
            data_server_options: options,
            ..StandaloneConfig::default()
        }
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
