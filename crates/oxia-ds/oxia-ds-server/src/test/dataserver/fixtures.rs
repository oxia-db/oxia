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

//! What the tests of a server on slots share: its configuration and its directory,
//! the shards that it finds there, and a client of its ports, which are on
//! 127.0.0.1.

use std::cell::RefCell;
use std::fmt::Debug;
use std::fs;
use std::io;
use std::iter;
use std::net::{Ipv4Addr, TcpListener, TcpStream, UdpSocket};
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::process::Command;
use std::rc::Rc;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use buffa::Message;
use bytes::Bytes;
use compio::runtime::JoinError;
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_auth::{AuthOptions, PROVIDER_OIDC, TOKEN_PREFIX};
use oxia_ds_config::{Config, InitialShards};
use oxia_ds_db::tests::{OnDisk, follow, open, output, put, puts, write_entry};
use oxia_ds_db::{Database, Factory, FactoryConfig};
use oxia_ds_shard::transport::{InstanceIdSource, ReplicationProvider, ReplicationProviderFactory};
use oxia_ds_slot::Manifest;
use oxia_error::{Code, Status};
use oxia_key::compare::Encoder;
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::grpc::health::v1::HealthCheckResponse;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::replication::NewTermRequest;
use oxia_rpc::client::{Client, ClientStream, build_endpoint};
use oxia_rt::{JoinHandle, spawn};
use oxia_tls::{ClientTlsConfig, TlsOptions};
use roble::{FileFs, Fs};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;

use crate::error::DataServerError;
use crate::{CancellationToken, DataServer, Lifecycle};

pub(super) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
pub(super) const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
pub(super) const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
pub(super) const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
pub(super) const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
pub(super) const PUSH_SHARD_ASSIGNMENTS: &str =
    "/replication.OxiaCoordination/PushShardAssignments";
pub(super) const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";
pub(super) const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";
pub(super) const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";
pub(super) const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
pub(super) const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";
pub(super) const WATCH: &str = "/grpc.health.v1.Health/Watch";

/// The id of the instance that the tests bind the servers to, as a call of the
/// cluster carries it.
pub(super) const INSTANCE: [(&str, &str); 1] = [("instance-id", "cluster-a")];

/// Whether no server listens on `ports`.
pub(super) fn are_free(ports: [u16; 2]) -> bool {
    let mut ports = ports.iter();
    ports.all(|&port| TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok())
}

/// Waits until no server listens on `ports`.
pub(super) async fn wait_free(ports: [u16; 2]) {
    for _ in 0..60_000 {
        if are_free(ports) {
            return;
        }
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
    panic!("a server still listens on one of {ports:?}");
}

/// A server with `config`, in a context that only it cancels.
pub(super) fn new_server(config: Config) -> DataServer {
    DataServer::new(CancellationToken::new(), config)
}

/// A server with the settings of `oxia-rs standalone`, in a context that only it cancels: it leads
/// `shards` by itself, and records no checksums.
pub(super) fn standalone(config: Config, shards: InitialShards) -> DataServer {
    standalone_in(CancellationToken::new(), config, shards)
}

/// The same, in the context `ctx`.
pub(super) fn standalone_in(
    ctx: CancellationToken,
    mut config: Config,
    shards: InitialShards,
) -> DataServer {
    config.scheduler.checksum.interval = oxia_yaml::Duration::from_secs(-1);
    DataServer::new(ctx, config).initial_shards(shards)
}

/// A server as [`new_server`] makes, whose leaders call their followers through the provider that
/// `new_provider` makes on each data slot.
pub(super) fn new_server_with<R: ReplicationProvider + 'static>(
    config: Config,
    new_provider: impl Fn(Option<ClientTlsConfig>, InstanceIdSource) -> Rc<R> + Send + Sync + 'static,
) -> DataServer<FileFs, R> {
    let replication = ReplicationProviderFactory::new(new_provider);
    DataServer::with_providers(CancellationToken::new(), config, FileFs, replication)
}

/// A server that runs on a task of its own, beside the test. Dropped, it is one that is dropped as
/// it runs.
#[derive(Debug)]
pub(super) struct Running {
    pub(super) ctx: CancellationToken,
    config: Config,
    serving: JoinHandle<Result<(), DataServerError>>,
}

impl Running {
    pub(super) fn public_port(&self) -> u16 {
        port_of(&self.config.server.public.bind_address)
    }

    pub(super) fn internal_port(&self) -> u16 {
        port_of(&self.config.server.internal.bind_address)
    }

    /// It is served after the others: [`get_metrics`] waits for it.
    pub(super) fn metrics_port(&self) -> u16 {
        port_of(&self.config.observability.metric.bind_address)
    }

    /// Has the server end, as its host does, and waits until it has closed.
    pub(super) async fn close(self) -> Result<(), DataServerError> {
        self.ctx.cancel();
        self.serving.await.unwrap()
    }

    /// Waits until the server panics, and returns what it says.
    pub(super) async fn panicked(self) -> String {
        let ended = oxia_rt::timeout(LIMIT, self.serving).await;
        match ended.expect("the server goes on") {
            Err(JoinError::Panicked(panic)) => match panic.downcast::<&str>() {
                Ok(message) => (*message).to_owned(),
                Err(panic) => *panic.downcast::<String>().unwrap(),
            },
            ended => panic!("{ended:?}"),
        }
    }
}

fn port_of(address: &str) -> u16 {
    address.rsplit_once(':').unwrap().1.parse().unwrap()
}

/// Runs `server`: its ports answer. Fails as the server does, if it ends first.
pub(super) async fn boot<F, R>(server: DataServer<F, R>) -> Result<Running, DataServerError>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationProvider + 'static,
{
    let (ctx, config) = (server.ctx.clone(), server.config.config().clone());
    let has_internal = server.initial_shards.is_none();
    let serving = spawn(run(server));
    let answer = async {
        while !(serving.is_finished() || answers(&config, has_internal).await) {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    };
    oxia_rt::timeout(LIMIT, answer).await.unwrap();
    if serving.is_finished() {
        return Err(serving.await.unwrap().expect_err("nothing cancels it"));
    }
    Ok(Running {
        ctx,
        config,
        serving,
    })
}

/// How long a server may take to answer, or to fail: far longer than any does.
const LIMIT: Duration = Duration::from_secs(60);

/// Why `server` fails to start.
pub(super) async fn start_error<F, R>(server: DataServer<F, R>) -> DataServerError
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationProvider + 'static,
{
    let ended = oxia_rt::timeout(LIMIT, run(server)).await;
    ended.expect("the server starts").unwrap_err()
}

/// Runs `server` until it ends, and closes it, as a binary does.
async fn run<F, R>(mut server: DataServer<F, R>) -> Result<(), DataServerError>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationProvider + 'static,
{
    server.bootstrap().await?;
    server.close().await
}

/// Whether the public port of the server of `config` answers a health check, and its internal one if
/// it `has_internal`: over the TLS of the port, and with a refusal if the port checks the tokens.
pub(super) async fn answers(config: &Config, has_internal: bool) -> bool {
    let (public, internal) = (&config.server.public, &config.server.internal);
    let internal = has_internal.then_some(internal);
    for port in iter::once(public).chain(internal) {
        let tls = TlsOptions {
            enabled: Some(port.tls.is_enabled()),
            insecure_skip_verify: port.tls.is_enabled(),
            ..TlsOptions::default()
        };
        let endpoint = build_endpoint(&port.bind_address, tls.try_into_client_tls_conf().unwrap());
        let client = Client::new(endpoint.unwrap().connect_lazy());
        let timeout = Some(Duration::from_secs(1));
        let checked = client.invoke(HEALTH_CHECK, Bytes::new(), HeaderMap::new(), timeout);
        let answers = match checked.await {
            Ok(checked) => checked == health(ServingStatus::SERVING),
            Err(status) => status.code() == Code::Unauthenticated,
        };
        if !answers {
            return false;
        }
    }
    true
}

/// Has every thread of the process that logs a line that starts with one of `bugs` panic, once it
/// has said so to the receiver. The test must have the process to itself ([`run_alone`]).
pub(super) fn panic_on_logs(bugs: &'static [&'static str]) -> UnboundedReceiver<()> {
    let (panics, panicked) = unbounded_channel();
    let logger = tracing_subscriber::registry().with(BuggyLogger { bugs, panics });
    logger.init();
    panicked
}

/// It reads each event by itself: the formatter of `tracing_subscriber` keeps the line that its
/// writer panicked on, and gives it again with the next one, here that of the panic.
struct BuggyLogger {
    bugs: &'static [&'static str],
    panics: UnboundedSender<()>,
}

impl<S: Subscriber> Layer<S> for BuggyLogger {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut message = Logged::default();
        event.record(&mut message);
        if self.bugs.iter().any(|&bug| message.0.starts_with(bug)) {
            self.panics.send(()).unwrap();
            panic!("a bug");
        }
    }
}

/// The message of an event.
#[derive(Default)]
struct Logged(String);

impl Visit for Logged {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

/// The configuration of a server of `cores` on [free ports](DataDir::free_port), with
/// its database in `dir`, and its WAL in a directory of it.
pub(super) fn config(cores: usize, dir: &DataDir) -> Config {
    let mut config = Config::default();
    config.server.cores = cores;
    config.server.public.bind_address = dir.free_address();
    config.server.internal.bind_address = dir.free_address();
    config.storage.database.dir.clone_from(&dir.0);
    config.storage.wal.dir = dir.0.join("wal");
    config.observability.metric.bind_address = dir.free_address();
    config
}

/// Writes the shard 0 of `namespace` of the server in `dir`, before it starts:
/// its log holds the writes of `entries`, of term 1, and its database applied
/// those up to `applied`, as a trimming of the log leaves them. Each write
/// puts `key-<offset>`. The server is bound to [`INSTANCE`].
pub(super) async fn seed_shard(
    dir: &DataDir,
    namespace: &str,
    entries: RangeInclusive<i64>,
    applied: i64,
) {
    let manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
    manifest.set_instance_id("cluster-a").await.unwrap();
    let key_sorting = Some(Encoder::Hierarchical);
    // The entries record notifications, as those of a term that has them
    let mut db = open(&databases(dir), namespace, 0, key_sorting).await;
    let wal = open_log(dir, namespace, *entries.start(), 1).await;
    for offset in 0..=entries.end().max(&applied).to_owned() {
        let entry = write_entry(offset, puts(vec![put(format!("key-{offset}"), "value")]));
        if entries.contains(&offset) {
            let appended = wal
                .append(wal.next_offset(), &entry.encode_to_vec())
                .await
                .unwrap();
            assert_eq!(appended.offset, offset as u64);
        }
        if offset <= applied {
            follow(&mut db, &entry).await.unwrap();
        }
    }
    wal.close().await.unwrap();
    db.close().await.unwrap();
}

/// What opens the databases of the server in `dir`, as the server does.
pub(super) fn databases(dir: &DataDir) -> Factory {
    let config = FactoryConfig {
        data_dir: dir.0.clone(),
        cache_size_mb: 1,
        ..FactoryConfig::default()
    };
    Factory::new(FileFs, config)
}

/// Opens the log of the shard 0 of `namespace` of the server in `dir`, in the
/// Go WAL's format, as the server does: one it creates starts at `first`,
/// chained after `previous_crc`. Nothing trims it.
pub(super) async fn open_log(
    dir: &DataDir,
    namespace: &str,
    first: i64,
    previous_crc: u32,
) -> fanwal::Log {
    let path = dir.0.join("wal").join(namespace).join("shard-0");
    fanwal::Log::builder(path)
        .format(fanwal::Format::V1)
        .initial_offset(u64::try_from(first).unwrap())
        .initial_crc(previous_crc)
        .open()
        .await
        .unwrap()
}

/// Binds the server of `dir` to the instance of [`INSTANCE`], before it
/// starts, without any shard.
pub(super) async fn bind_instance(dir: &DataDir) {
    let manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
    manifest.set_instance_id("cluster-a").await.unwrap();
}

/// The `NewTerm` of the shard 0 of the default namespace for `term`.
pub(super) fn new_term_request(term: i64) -> NewTermRequest {
    NewTermRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        shard: 0,
        term,
        ..NewTermRequest::default()
    }
}

/// A client of the server on `port`, whose calls name the authority `a:1`.
pub(super) fn connect(port: u16) -> Client {
    let endpoint = build_endpoint(&format!("127.0.0.1:{port}"), None).unwrap();
    Client::new(endpoint.origin("a:1".parse().unwrap()).connect_lazy())
}

/// The answer to a call: its stream, or the status that it failed to open with.
pub(super) struct Answer(Result<ClientStream, Status>);

impl Answer {
    /// The next message, or None once the call has ended.
    pub(super) async fn next(&self) -> Option<Bytes> {
        let stream = self.0.as_ref().ok()?;
        stream.message().await.ok().flatten()
    }

    /// The messages that the test hasn't taken, once the call has ended.
    pub(super) async fn end(self) -> Result<Vec<Bytes>, Status> {
        let stream = self.0?;
        let mut messages = Vec::new();
        while let Some(message) = stream.message().await? {
            messages.push(message);
        }
        Ok(messages)
    }
}

/// Starts a call to `path` with the headers `fields`, whose request is
/// `messages`.
pub(super) async fn start(
    client: &Client,
    path: &str,
    fields: &[(&'static str, &str)],
    messages: &[&[u8]],
) -> Answer {
    let headers = fields.iter().map(|&(name, value)| {
        let value = HeaderValue::from_str(value).unwrap();
        (HeaderName::from_static(name), value)
    });
    let opened = client
        .open(path, headers.collect::<HeaderMap>(), None)
        .await;
    if let Ok(stream) = &opened {
        for message in messages {
            // Fails once the call has ended, and the answer says why
            let _ = stream.send_message(Bytes::copy_from_slice(message)).await;
        }
        stream.close_send();
    }
    Answer(opened)
}

/// Calls `path` with the headers `fields` and `request`, which has one answer.
pub(super) async fn call<Res: Message + Default>(
    client: &Client,
    path: &str,
    fields: &[(&'static str, &str)],
    request: &impl Message,
) -> Result<Res, Status> {
    let answer = start(client, path, fields, &[&request.encode_to_vec()]).await;
    let messages = answer.end().await?;
    Ok(Res::decode_from_slice(&messages[0]).unwrap())
}

/// Calls `path` of the coordination service with `request`, as the coordinator
/// of [`INSTANCE`].
pub(super) async fn coordinate<Res: Message + Default>(
    client: &Client,
    path: &str,
    request: &impl Message,
) -> Res {
    let answered = call(client, path, &INSTANCE, request).await;
    answered.unwrap_or_else(|status| panic!("{path}: {status}"))
}

/// Binds the server of `client` to the instance of [`INSTANCE`].
pub(super) async fn bind(client: &Client) {
    let bound = start(client, HANDSHAKE, &[], &[b"\x0a\x09cluster-a"]).await;
    bound.end().await.unwrap();
}

/// Checks that the server of `client` says that it is ready.
pub(super) async fn assert_ready(client: &Client) {
    let readiness = b"\x0a\x0eoxia-readiness";
    let ready = start(client, HEALTH_CHECK, &[], &[readiness]).await;
    assert_eq!(ready.end().await.unwrap(), [health(ServingStatus::SERVING)]);
}

/// Waits until the server of `client` is ready: it has its first assignments.
pub(super) async fn wait_ready(client: &Client) {
    let ready = async {
        loop {
            let asked = start(client, HEALTH_CHECK, &[], &[b"\x0a\x0eoxia-readiness"]).await;
            match asked.end().await {
                Ok(answer) if answer == [health(ServingStatus::SERVING)] => return,
                _ => oxia_rt::sleep(Duration::from_millis(1)).await,
            }
        }
    };
    oxia_rt::timeout(LIMIT, ready).await.unwrap();
}

/// The message of the health service that says `status`.
pub(super) fn health(status: ServingStatus) -> Bytes {
    let response = HealthCheckResponse {
        status: status.into(),
        ..Default::default()
    };
    Bytes::from(response.encode_to_vec())
}

/// The response to a GET of `/metrics` on `port` of 127.0.0.1, once a server listens there.
pub(super) async fn get_metrics(port: u16) -> String {
    let connecting = async {
        loop {
            match TcpStream::connect((Ipv4Addr::LOCALHOST, port)) {
                Ok(stream) => return stream,
                Err(_) => oxia_rt::sleep(Duration::from_millis(1)).await,
            }
        }
    };
    let mut stream = oxia_rt::timeout(LIMIT, connecting).await.unwrap();
    let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    io::Write::write_all(&mut stream, request.as_bytes()).unwrap();
    let mut response = String::new();
    io::Read::read_to_string(&mut stream, &mut response).unwrap();
    response
}

/// Held by each test that binds ports, while it runs, as Go runs the tests of
/// a package one at a time: a port that a test frees stays free until it
/// binds it again.
pub(super) fn ports() -> MutexGuard<'static, ()> {
    static PORTS: Mutex<()> = Mutex::new(());
    PORTS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A directory of a test, which it doesn't have yet, and which goes once
/// dropped, and the ports of the servers of the test.
pub(super) struct DataDir(pub(super) PathBuf, Option<OnDisk>, RefCell<Vec<UdpSocket>>);

impl DataDir {
    pub(super) fn new(name: &str) -> Self {
        let mut dir = Self::for_child(name);
        dir.1 = Some(OnDisk::new());
        dir
    }

    /// One for a process of the test, which has no store on disk in this one.
    pub(super) fn for_child(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("oxia-ds-server-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        DataDir(dir, None, RefCell::default())
    }

    /// A port of 127.0.0.1 that no server has, for one that starts later.
    ///
    /// Until it does, the system may give the port to another test too, of this process or of
    /// another, and their servers could then share it, as the slots of one do. So each test keeps the
    /// UDP port of the same number, which only one can have, as long as its directory.
    pub(super) fn free_port(&self) -> u16 {
        loop {
            let picked = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            let port = picked.local_addr().unwrap().port();
            if let Ok(kept) = UdpSocket::bind((Ipv4Addr::LOCALHOST, port)) {
                self.2.borrow_mut().push(kept);
                return port;
            }
        }
    }

    /// The address of a [free port](Self::free_port).
    pub(super) fn free_address(&self) -> String {
        format!("127.0.0.1:{}", self.free_port())
    }
}

impl Drop for DataDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// The value of the series of the metric `name` in `text`, as the endpoint
/// of the metrics gives it, whose labels have each of `labels`, written
/// `key="value"`.
pub(super) fn value(text: &str, name: &str, labels: &[&str]) -> Option<f64> {
    text.lines().find_map(|line| {
        let series = line.strip_prefix(name)?;
        if !series.starts_with(['{', ' ']) {
            return None;
        }
        let (series, value) = series.rsplit_once(' ')?;
        let matches = labels.iter().all(|label| series.contains(label));
        matches.then(|| value.parse().unwrap())
    })
}

/// Runs the test `test` of the module `module` (its `module_path!()`) again, in
/// a process of its own, whose current directory is `dir`, and returns whether
/// it did: false in that process, which then runs the test.
pub(super) fn run_alone(module: &str, test: &str, dir: &DataDir) -> bool {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return false;
    }
    let (_, module) = module.split_once("::").unwrap();
    let name = format!("{module}::{test}");
    fs::create_dir_all(&dir.0).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap());
    let child = child.args([name.as_str(), "--exact"]).env(CHILD, "1");
    let output = output(child.current_dir(&dir.0));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
    true
}

/// Has the public port of `config` check the tokens of an issuer, whose key goes
/// in `dir`, and returns the header of a call with a token of it.
pub(super) fn authenticate(config: &mut Config, dir: &DataDir) -> String {
    let issuer = "https://issuer.example.com";
    let signing = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    fs::create_dir_all(&dir.0).unwrap();
    let key_file = dir.0.join("token-key.pem");
    fs::write(&key_file, signing.public_key_pem()).unwrap();
    let params = serde_json::json!({
        "issuers": {issuer: {"allowedAudiences": "oxia", "staticKeyFile": key_file}},
    });
    config.server.public.auth = AuthOptions {
        provider: PROVIDER_OIDC.to_owned(),
        provider_params: params.to_string(),
        ..AuthOptions::default()
    };
    let expiry = SystemTime::now() + Duration::from_secs(3600);
    let expiry = expiry.duration_since(UNIX_EPOCH).unwrap().as_secs();
    let claims = serde_json::json!({"iss": issuer, "aud": "oxia", "sub": "user", "exp": expiry});
    let signing = signing.serialize_pem();
    let signing = jsonwebtoken::EncodingKey::from_ed_pem(signing.as_bytes()).unwrap();
    let header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
    let token = jsonwebtoken::encode(&header, &claims, &signing).unwrap();
    format!("{TOKEN_PREFIX}{token}")
}
