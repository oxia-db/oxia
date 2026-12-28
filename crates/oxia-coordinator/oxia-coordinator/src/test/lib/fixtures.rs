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

use std::cell::RefCell;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpListener, UdpSocket};
use std::process;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use buffa::Message;
use http::HeaderMap;
use oxia_error::{Code, Status};
use oxia_coord_metadata::{Document, MemoryProvider, MemoryStore, MetadataProvider};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse};
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, Coordinator as CoordinatorIdentity, DataServerIdentity,
    ListNamespacesResponse, Namespace,
};
use oxia_rpc::client::{Client, build_endpoint};
use oxia_rpc::server::GrpcPortConfig;
use oxia_rt::{JoinHandle, spawn};
use oxia_tls::TlsOptions;
use tracing::subscriber::{DefaultGuard, NoSubscriber};
use tracing::{Dispatch, Level};

use crate::config::{Config, PROVIDER_MEMORY};
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;
use crate::rpc::tests::FakeDataServers;
use crate::{CancellationToken, Coordinator, Lifecycle};

/// How long a test waits for what is to come: far longer than anything takes.
const LIMIT: Duration = Duration::from_secs(30);

/// The coordinator that the tests start.
pub(crate) const NAME: &str = "coordinator-0";

/// What the coordinators of a test share: the documents, and the machine, whose ports only one test at a
/// time has, so that one that a test frees stays free.
pub(crate) struct Fixture {
    pub(crate) store: MemoryStore,
    /// The UDP ports of the numbers that the test has picked, which only one test can have.
    kept: RefCell<Vec<UdpSocket>>,
    _turn: MutexGuard<'static, ()>,
}

impl Fixture {
    /// Without any document.
    pub(crate) fn new() -> Self {
        static TURN: Mutex<()> = Mutex::new(());
        Fixture {
            store: MemoryStore::new(),
            kept: RefCell::default(),
            _turn: TURN.lock().unwrap_or_else(PoisonError::into_inner),
        }
    }

    /// With the documents `config` and `status`.
    pub(crate) async fn with(config: ClusterConfiguration, status: ClusterStatus) -> Self {
        let fixture = Self::new();
        fixture.put(&config).await;
        fixture.put(&status).await;
        fixture
    }

    /// Stores `document` over the one that there is, as someone else than the coordinators.
    pub(crate) async fn put<D: Document>(&self, document: &D) {
        let provider = MemoryProvider::new(&self.store, "test");
        let version = provider.load::<D>().await.unwrap().version;
        provider.store(document, &version).await.unwrap();
    }

    /// The document that is stored.
    pub(crate) async fn stored<D: Document>(&self) -> D {
        let provider = MemoryProvider::new(&self.store, "test");
        provider.load().await.unwrap().document
    }

    /// An address of 127.0.0.1 that nobody has, for a server that starts later. Its port is below those that a
    /// system gives its clients, of this process or of another: one could have it before the server otherwise.
    pub(crate) fn free_address(&self) -> String {
        let ports = (10_000..15_000).cycle();
        for port in ports.skip(process::id() as usize % 5_000) {
            let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            if let Ok(kept) = UdpSocket::bind(address)
                && TcpListener::bind(address).is_ok()
            {
                self.kept.borrow_mut().push(kept);
                return address.to_string();
            }
        }
        unreachable!("the ports have no end")
    }

    /// The configuration of the coordinator [`NAME`], on free ports, without metrics.
    pub(crate) fn config(&self) -> Config {
        let mut config = Config::default();
        config.metadata.name = NAME.to_owned();
        config.metadata.provider_name = PROVIDER_MEMORY.to_owned();
        config.server.public.bind_address = self.free_address();
        config.server.internal.bind_address = self.free_address();
        config.observability.metric.enabled = Some(false);
        config
    }

    /// The coordinator of `config`, in the context `ctx`, on the documents of the test, whose data servers are
    /// scripted.
    pub(crate) fn coordinator(
        &self,
        ctx: CancellationToken,
        config: Config,
    ) -> Coordinator<MemoryProvider, FakeDataServers> {
        let store = self.store.clone();
        Coordinator::with_providers(
            ctx,
            config,
            move |_, config| Ok(MemoryProvider::new(&store, &config.name)),
            |_, _| FakeDataServers::default(),
        )
    }

    /// Runs the coordinator of [`config`](Self::config), once its ports answer, whether it leads or not.
    pub(crate) async fn boot(&self) -> Running {
        boot(self.config(), |ctx, config| self.coordinator(ctx, config)).await
    }

    /// Runs it, once it leads.
    pub(crate) async fn lead(&self) -> Running {
        let running = self.boot().await;
        running.wait_until_it_leads().await;
        running
    }
}

/// A coordinator that runs on a task of its own, beside the test. Dropped, it is one that is dropped as it
/// runs.
pub(crate) struct Running {
    pub(crate) ctx: CancellationToken,
    /// Clients of its two ports.
    pub(crate) public: Client,
    pub(crate) internal: Client,
    pub(crate) serving: JoinHandle<Result<(), CoordinatorError>>,
}

impl Running {
    /// Calls `method` of the admin service with `request`.
    pub(crate) async fn call<Res: Message + Default>(
        &self,
        method: &str,
        request: &impl Message,
    ) -> Result<Res, Status> {
        let path = format!("/io.oxia.proto.v1.OxiaAdmin/{method}");
        let request = request.encode_to_bytes();
        let answer = self
            .public
            .invoke(&path, request, HeaderMap::new(), Some(LIMIT))
            .await?;
        Ok(Res::decode_from_slice(&answer).unwrap())
    }

    /// Why it refuses the admin calls, None if it leads.
    pub(crate) async fn refusal(&self) -> Option<Status> {
        let listed: Result<ListNamespacesResponse, _> =
            self.call("ListNamespaces", &ClusterStatus::default()).await;
        listed.err()
    }

    pub(crate) async fn wait_until_it_leads(&self) {
        let start = Instant::now();
        while let Some(refusal) = self.refusal().await {
            assert!(start.elapsed() < LIMIT, "it doesn't lead: {refusal}");
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Has it end, as its host does, and waits until it has closed.
    pub(crate) async fn close(self) -> Result<(), CoordinatorError> {
        self.ctx.cancel();
        self.serving.await.unwrap()
    }
}

/// Runs `coordinator` until it ends, and closes it, as a binary does.
pub(crate) async fn run<P: MetadataProvider, C: CoordinationProvider>(
    mut coordinator: Coordinator<P, C>,
) -> Result<(), CoordinatorError> {
    coordinator.bootstrap().await?;
    coordinator.close().await
}

/// Runs the coordinator that `new` makes from its context and `config`, once its ports answer.
pub(crate) async fn boot<P: MetadataProvider, C: CoordinationProvider>(
    config: Config,
    new: impl FnOnce(CancellationToken, Config) -> Coordinator<P, C>,
) -> Running {
    let server = &config.server;
    let ports = [server.public.clone(), server.internal.clone()];
    let ctx = CancellationToken::new();
    let serving = spawn(run(new(ctx.clone(), config)));
    let start = Instant::now();
    for port in &ports {
        loop {
            match check_health(&connect(port), "").await {
                Ok(_) => break,
                // It checks the tokens
                Err(refused) if refused.code() == Code::Unauthenticated => break,
                Err(_) => {}
            }
            assert!(
                !serving.is_finished(),
                "it doesn't start: {:?}",
                serving.await
            );
            assert!(start.elapsed() < LIMIT, "it doesn't answer");
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    }
    let [public, internal] = ports.map(|port| connect(&port));
    Running {
        ctx,
        public,
        internal,
        serving,
    }
}

/// A client of `port`, over TLS if it has it, whoever signed its certificate.
pub(crate) fn connect(port: &GrpcPortConfig) -> Client {
    let is_enabled = port.tls.is_enabled();
    let tls = TlsOptions {
        enabled: Some(is_enabled),
        insecure_skip_verify: is_enabled,
        ..TlsOptions::default()
    };
    let tls = tls.try_into_client_tls_conf().unwrap();
    Client::new(
        build_endpoint(&port.bind_address, tls)
            .unwrap()
            .connect_lazy(),
    )
}

/// What the port of `client` says of the health of `service`, which is empty for the whole coordinator.
pub(crate) async fn check_health(client: &Client, service: &str) -> Result<ServingStatus, Status> {
    let request = HealthCheckRequest {
        service: service.to_owned(),
        ..Default::default()
    };
    let (path, request) = ("/grpc.health.v1.Health/Check", request.encode_to_bytes());
    let timeout = Some(Duration::from_secs(1));
    let answer = client
        .invoke(path, request, HeaderMap::new(), timeout)
        .await?;
    Ok(serving_status(&answer))
}

pub(crate) fn serving_status(message: &[u8]) -> ServingStatus {
    let response = HealthCheckResponse::decode_from_slice(message).unwrap();
    response.status.as_known().unwrap()
}

pub(crate) fn is_free(address: &str) -> bool {
    TcpListener::bind(address).is_ok()
}

/// The data server `name`, or one without a name whose internal address is `internal-<number>`.
pub(crate) fn data_server(name: Option<&str>, number: usize) -> DataServerIdentity {
    DataServerIdentity {
        name: name.map(str::to_owned),
        public: format!("public-{number}"),
        internal: format!("internal-{number}"),
        ..Default::default()
    }
}

/// A configuration with the data servers `server-1`, up to `count`.
pub(crate) fn data_servers(count: usize) -> ClusterConfiguration {
    let names = (1..=count).map(|number| (format!("server-{number}"), number));
    ClusterConfiguration {
        servers: names
            .map(|(name, number)| data_server(Some(&name), number))
            .collect(),
        ..Default::default()
    }
}

pub(crate) fn namespace(name: &str, shards: u32, replication_factor: u32) -> Namespace {
    Namespace {
        name: name.to_owned(),
        initial_shard_count: shards,
        replication_factor,
        ..Default::default()
    }
}

/// The coordinator `name` of a configuration, whose public port is on the host of this name.
pub(crate) fn coordinator(name: &str) -> CoordinatorIdentity {
    CoordinatorIdentity {
        name: name.to_owned(),
        public_address: format!("{name}.example.com:6651"),
        ..Default::default()
    }
}

/// What the thread of a test logs, instead of its output.
pub(crate) struct CapturedLogs {
    output: Output,
    _logger: DefaultGuard,
    /// tracing asks a subscriber once whether it wants a line, as long as it is the only one: another test,
    /// without any, could have the answer kept for this one.
    _other: Dispatch,
}

impl CapturedLogs {
    /// Of `level` and above.
    pub(crate) fn new(level: Level) -> Self {
        let other = Dispatch::new(NoSubscriber::default());
        let output = Output::default();
        let writer = output.clone();
        let logger = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(level)
            .with_writer(move || writer.clone())
            .finish();
        CapturedLogs {
            output,
            _logger: tracing::subscriber::set_default(logger),
            _other: other,
        }
    }

    /// The lines so far.
    pub(crate) fn lines(&self) -> Vec<String> {
        let output = self.output.0.lock().unwrap();
        let output = String::from_utf8_lossy(&output);
        output.lines().map(str::to_owned).collect()
    }
}

#[derive(Clone, Default)]
struct Output(Arc<Mutex<Vec<u8>>>);

impl io::Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Waits until `condition` is true.
pub(crate) async fn eventually(condition: impl Fn() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < LIMIT, "it never comes");
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
}
