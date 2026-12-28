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
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr, TcpListener, UdpSocket};
use std::process;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use buffa::Message;
use grpc_compio::BoxError;
use http::HeaderMap;
use oxia_async::CancellationToken;
use oxia_coord_config::{Config, MetadataConfig, PROVIDER_MEMORY};
use oxia_coord_ctl::rpc::CoordinationProvider;
use oxia_coord_ctl::rpc::tests::FakeDataServers;
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{Document, MemoryProvider, MemoryStore, MetadataProvider};
use oxia_error::{Code, Status};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse};
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, Coordinator as CoordinatorIdentity, DataServerIdentity,
    ListNamespacesResponse, Namespace,
};
use oxia_rpc::client::{Client, build_endpoint};
use oxia_rpc::server::{GrpcPortConfig, GrpcServer};
use oxia_rt::{JoinHandle, spawn};
use oxia_tls::TlsOptions;

use crate::CoordinatorSlot;

/// How long a test waits for what is to come: far longer than anything takes.
const LIMIT: Duration = Duration::from_secs(30);

/// The coordinator that the tests start.
pub const NAME: &str = "coordinator-0";

/// What the coordinators of a test share: the documents, and the machine, whose ports only one test at a
/// time has, so that one that a test frees stays free.
pub struct Fixture {
    pub store: MemoryStore,
    /// The UDP ports of the numbers that the test has picked, which only one test can have.
    kept: RefCell<Vec<UdpSocket>>,
    _turn: MutexGuard<'static, ()>,
}

impl Fixture {
    /// Without any document.
    pub fn new() -> Self {
        static TURN: Mutex<()> = Mutex::new(());
        Fixture {
            store: MemoryStore::new(),
            kept: RefCell::default(),
            _turn: TURN.lock().unwrap_or_else(PoisonError::into_inner),
        }
    }

    /// With the documents `config` and `status`.
    pub async fn with(config: ClusterConfiguration, status: ClusterStatus) -> Self {
        let fixture = Self::new();
        fixture.put(&config).await;
        fixture.put(&status).await;
        fixture
    }

    /// Stores `document` over the one that there is, as someone else than the coordinators.
    pub async fn put<D: Document>(&self, document: &D) {
        let provider = MemoryProvider::new(&self.store, "test");
        let version = provider.load::<D>().await.unwrap().version;
        provider.store(document, &version).await.unwrap();
    }

    /// The document that is stored.
    pub async fn stored<D: Document>(&self) -> D {
        let provider = MemoryProvider::new(&self.store, "test");
        provider.load().await.unwrap().document
    }

    /// An address of 127.0.0.1 that nobody has, for a server that starts later. Its port is below those that a
    /// system gives its clients, of this process or of another: one could have it before the server otherwise.
    pub fn free_address(&self) -> String {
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
    pub fn config(&self) -> Config {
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
    /// Runs the slot of the coordinator of [`config`](Self::config), on the documents of the test, whose data
    /// servers are scripted, once its ports answer, whether it leads or not.
    pub async fn boot(&self) -> Running<BoxError> {
        let store = self.store.clone();
        boot(self.config(), move |ctx, config| {
            serve(
                ctx,
                config,
                move |_, config| Ok(MemoryProvider::new(&store, &config.name)),
                |_| FakeDataServers::default(),
            )
        })
        .await
    }

    /// Runs it, once it leads.
    pub async fn lead(&self) -> Running<BoxError> {
        let running = self.boot().await;
        running.wait_until_it_leads().await;
        running
    }
}

/// A coordinator, or its slot, that runs on a task of its own, beside the test. Dropped, it is one that is
/// dropped as it runs.
pub struct Running<E> {
    pub ctx: CancellationToken,
    /// Clients of its two ports.
    pub public: Client,
    pub internal: Client,
    pub serving: JoinHandle<Result<(), E>>,
}

impl<E> Running<E> {
    /// Calls `method` of the admin service with `request`.
    pub async fn call<Res: Message + Default>(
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
    pub async fn refusal(&self) -> Option<Status> {
        let listed: Result<ListNamespacesResponse, _> =
            self.call("ListNamespaces", &ClusterStatus::default()).await;
        listed.err()
    }

    pub async fn wait_until_it_leads(&self) {
        let start = Instant::now();
        while let Some(refusal) = self.refusal().await {
            assert!(start.elapsed() < LIMIT, "it doesn't lead: {refusal}");
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Has it end, as its host does, and waits until it has closed.
    pub async fn close(self) -> Result<(), E> {
        self.ctx.cancel();
        self.serving.await.unwrap()
    }
}

/// Runs the slot of a coordinator in the context `ctx`, as a `Coordinator` does without its metrics, until
/// `ctx` is cancelled, then closes it.
///
/// # Panics
///
/// If the slot ends before `ctx` is cancelled.
pub async fn serve<P: MetadataProvider, C: CoordinationProvider>(
    ctx: CancellationToken,
    config: Config,
    new_metadata_provider: impl Fn(CancellationToken, &MetadataConfig) -> Result<P, MetadataError>
    + Send
    + Sync
    + 'static,
    new_coordination_provider: impl Fn(String) -> C + Send + 'static,
) -> Result<(), BoxError> {
    let config = config.complete()?;
    let internal = GrpcServer::new("internal gRPC", &config.server.internal).await?;
    let public = GrpcServer::new("public gRPC", &config.server.public).await?;
    let mut slot = CoordinatorSlot::bootstrap(
        ctx.clone(),
        config,
        None,
        Arc::new(new_metadata_provider),
        new_coordination_provider,
        public,
        internal,
    );
    let ready = tokio::select! {
        biased;
        () = ctx.cancelled() => Ok(()),
        ready = slot.ready() => ready,
    };
    if ready.is_ok() {
        tokio::select! {
            biased;
            () = ctx.cancelled() => {}
            ended = &mut slot => panic!("the slot of the coordinator failed: {ended:?}"),
        }
    }
    slot.shutdown();
    let closed = slot.await;
    ready?;
    Ok(closed?)
}

/// Runs what `serve` runs in its context and `config`, once its ports answer.
pub async fn boot<E: std::fmt::Debug + 'static, F: Future<Output = Result<(), E>> + 'static>(
    config: Config,
    serve: impl FnOnce(CancellationToken, Config) -> F,
) -> Running<E> {
    let server = &config.server;
    let ports = [server.public.clone(), server.internal.clone()];
    let ctx = CancellationToken::new();
    let serving = spawn(serve(ctx.clone(), config));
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
pub fn connect(port: &GrpcPortConfig) -> Client {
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
pub async fn check_health(client: &Client, service: &str) -> Result<ServingStatus, Status> {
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

pub fn serving_status(message: &[u8]) -> ServingStatus {
    let response = HealthCheckResponse::decode_from_slice(message).unwrap();
    response.status.as_known().unwrap()
}

pub fn is_free(address: &str) -> bool {
    TcpListener::bind(address).is_ok()
}

/// The data server `name`, or one without a name whose internal address is `internal-<number>`.
pub fn data_server(name: Option<&str>, number: usize) -> DataServerIdentity {
    DataServerIdentity {
        name: name.map(str::to_owned),
        public: format!("public-{number}"),
        internal: format!("internal-{number}"),
        ..Default::default()
    }
}

/// A configuration with the data servers `server-1`, up to `count`.
pub fn data_servers(count: usize) -> ClusterConfiguration {
    let names = (1..=count).map(|number| (format!("server-{number}"), number));
    ClusterConfiguration {
        servers: names
            .map(|(name, number)| data_server(Some(&name), number))
            .collect(),
        ..Default::default()
    }
}

pub fn namespace(name: &str, shards: u32, replication_factor: u32) -> Namespace {
    Namespace {
        name: name.to_owned(),
        initial_shard_count: shards,
        replication_factor,
        ..Default::default()
    }
}

/// The coordinator `name` of a configuration, whose public port is on the host of this name.
pub fn coordinator(name: &str) -> CoordinatorIdentity {
    CoordinatorIdentity {
        name: name.to_owned(),
        public_address: format!("{name}.example.com:6651"),
        ..Default::default()
    }
}

/// Waits until `condition` is true.
pub async fn eventually(condition: impl Fn() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < LIMIT, "it never comes");
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
}
