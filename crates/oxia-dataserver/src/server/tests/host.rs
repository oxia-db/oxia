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

#[test]
fn test_server_start_on_runs_on_its_host() {
    let simulation = Simulation::new(1);
    let runtime = simulation.runtime();
    let network = Rc::new(Network::default());
    simulation.block_on(async {
        let leader_host = TestHost::new(&network, simulation.node());
        let follower_host = TestHost::new(&network, simulation.node());
        let leader = Server::start_on(&leader_host, host_options(2))
            .await
            .unwrap();
        let follower = Server::start_on(&follower_host, host_options(2))
            .await
            .unwrap();
        assert_ne!(leader.internal_port(), follower.internal_port());
        assert_ne!(leader.public_port(), leader.internal_port());
        let follower_address = format!("127.0.0.1:{}", follower.internal_port());
        let leader_client = network.client(&runtime, leader.internal_port()).await;
        let follower_client = network.client(&runtime, follower.internal_port()).await;
        bind(&leader_client).await;
        bind(&follower_client).await;

        let head: NewTermResponse =
            coordinate(&follower_client, NEW_TERM, &new_term_request(1)).await;
        let _: NewTermResponse = coordinate(&leader_client, NEW_TERM, &new_term_request(1)).await;
        let become_leader = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: 0,
            term: 1,
            replication_factor: 2,
            follower_maps: [(
                follower_address.clone(),
                head.head_entry_id.into_option().unwrap(),
            )]
            .into_iter()
            .collect(),
            ..BecomeLeaderRequest::default()
        };
        let _: BecomeLeaderResponse =
            coordinate(&leader_client, BECOME_LEADER, &become_leader).await;
        let assignment = ShardAssignment {
            shard: 0,
            leader: format!("127.0.0.1:{}", leader.public_port()).into_bytes(),
            ..ShardAssignment::default()
        };
        let namespace = NamespaceShardsAssignment {
            assignments: vec![assignment],
            ..NamespaceShardsAssignment::default()
        };
        let assignments = ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            ..ShardAssignments::default()
        };
        let assignments = assignments.encode_to_vec();
        let messages: [&[u8]; 1] = [&assignments];
        let (pushed, _push) =
            start(&leader_client, PUSH_SHARD_ASSIGNMENTS, &INSTANCE, &messages).await;
        let (_, (code, message, _)) = answer(pushed).await;
        assert_eq!(code, "0", "{message}");
        let public_client = network.client(&runtime, leader.public_port()).await;
        let write = PbWriteRequest {
            puts: vec![put("key", "value")],
            ..PbWriteRequest::default()
        };
        let headers = [("shard-id", "0"), ("namespace", DEFAULT_NAMESPACE)];
        let messages: [&[u8]; 1] = [&write.encode_to_vec()];
        let (call, _send) = start(&public_client, WRITE_STREAM, &headers, &messages).await;
        let (messages, (code, message, _)) = answer(call).await;
        assert_eq!((code.as_str(), messages.len()), ("0", 1), "{message}");
        let status = GetStatusRequest {
            shard: 0,
            ..GetStatusRequest::default()
        };
        let status: GetStatusResponse = coordinate(&leader_client, GET_STATUS, &status).await;
        assert_eq!(status.commit_offset, 0);
        assert!(network.dials.borrow().contains(&follower_address));
        drop((leader_client, follower_client, public_client));
        leader.close().await;
        follower.close().await;
    });
    assert!(
        TestHost::manifest_written(&network),
        "each server wrote its MANIFEST on its disk"
    );
}

#[test]
fn test_server_start_on_refuses_authentication_on_a_port() {
    let simulation = Simulation::new(1);
    let network = Rc::new(Network::default());
    let host = TestHost::new(&network, simulation.node());
    let mut options = host_options(1);
    options.server.internal.auth.provider = PROVIDER_OIDC.to_owned();
    let error = simulation
        .block_on(Server::start_on(&host, options))
        .unwrap_err();
    assert!(matches!(error, StartError::Unsupported(_)), "{error}");
    assert_eq!(
        error.to_string(),
        "a host doesn't serve TLS or authentication on a port"
    );
}

#[test]
fn test_server_start_on_fails_as_its_host() {
    let simulation = Simulation::new(1);
    let network = Rc::new(Network::default());
    let host = TestHost::new(&network, simulation.node());
    let mut options = host_options(1);
    options.server.public.bind_address = "refused:0".to_owned();
    let error = simulation
        .block_on(Server::start_on(&host, options))
        .unwrap_err();
    assert!(matches!(error, StartError::Bind(_)), "{error}");

    let host = TestHost::new(&network, simulation.node());
    host.fs.fail_at(1);
    let error = simulation
        .block_on(Server::start_on(&host, host_options(1)))
        .unwrap_err();
    assert!(matches!(error, StartError::Snapshots(_)), "{error}");
}

#[test]
fn test_server_start_on_fails_when_its_cores_crash() {
    let simulation = Simulation::new(1);
    let network = Rc::new(Network::default());
    let mut host = TestHost::new(&network, simulation.node());
    let cores = simulation.node();
    cores.crash();
    host.cores = Some(cores);
    let error = simulation
        .block_on(Server::start_on(&host, host_options(1)))
        .unwrap_err();
    assert!(matches!(error, StartError::Stopped), "{error}");
    assert_eq!(error.to_string(), "a core stopped as the server started");
}

fn host_options(cores: usize) -> Options {
    let mut options = Options::default();
    options.server.cores = cores;
    options.server.public.bind_address = "127.0.0.1:0".to_owned();
    options.server.internal.bind_address = "127.0.0.1:0".to_owned();
    options.storage.database.dir = PathBuf::from("/data/db");
    options.storage.wal.dir = PathBuf::from("/data/wal");
    options.feature_flags.authority_validation = Some(false);
    options
}

#[derive(Default)]
struct Network {
    ports: RefCell<HashMap<String, Vec<Incoming>>>,
    next_port: Cell<u16>,
    dials: RefCell<Vec<String>>,
    disks: RefCell<Vec<SimFs>>,
}

impl Network {
    fn bind(&self, bind_address: &str, count: NonZeroUsize) -> Vec<MemoryListener> {
        let host = bind_address.rsplit_once(':').unwrap().0;
        self.next_port.set(self.next_port.get() + 1);
        let address: SocketAddr = format!("{host}:{}", 6000 + self.next_port.get())
            .parse()
            .unwrap();
        let (senders, listeners) = (0..count.get())
            .map(|_| {
                let (sender, connections) = unbounded_channel();
                let listener = MemoryListener {
                    address,
                    connections: RefCell::new(connections),
                };
                (sender, listener)
            })
            .unzip();
        self.ports.borrow_mut().insert(address.to_string(), senders);
        listeners
    }

    async fn client(&self, runtime: &Runtime, port: u16) -> SendRequest<Bytes> {
        let io = self.dial(&format!("127.0.0.1:{port}"), None).await.unwrap();
        let (client, connection) = h2::client::handshake(io).await.unwrap();
        runtime
            .spawn(async move {
                let _ = connection.await;
            })
            .detach();
        client
    }
}

impl Dialer for Network {
    fn dial(&self, address: &str, _: Option<ClientTlsConfig>) -> Dialed {
        self.dials.borrow_mut().push(address.to_owned());
        let (client, server) = tokio::io::duplex(1 << 16);
        let peer = SocketAddr::from((Ipv4Addr::LOCALHOST, 50000));
        let ports = self.ports.borrow();
        let sent = ports
            .get(address)
            .map(|cores| cores[0].send((server, peer)));
        Box::pin(async move {
            match sent {
                Some(Ok(())) => Ok(Box::new(client) as Box<dyn Io>),
                _ => Err(Status::new(Code::Unavailable, "connection refused")),
            }
        })
    }
}

type Incoming = UnboundedSender<(DuplexStream, SocketAddr)>;

struct MemoryListener {
    address: SocketAddr,
    connections: RefCell<UnboundedReceiver<(DuplexStream, SocketAddr)>>,
}

impl Listener for MemoryListener {
    type Stream = DuplexStream;

    fn local_addr(&self) -> SocketAddr {
        self.address
    }

    async fn accept(&self) -> io::Result<(DuplexStream, SocketAddr)> {
        let next = poll_fn(|cx| self.connections.borrow_mut().poll_recv(cx)).await;
        next.ok_or_else(|| io::Error::other("unbound"))
    }

    async fn close(self) {}
}

struct TestHost {
    network: Rc<Network>,
    node: Node,
    cores: Option<Node>,
    control: Cell<bool>,
    fs: SimFs,
}

impl TestHost {
    fn new(network: &Rc<Network>, node: Node) -> TestHost {
        let fs = SimFs::new();
        network.disks.borrow_mut().push(fs.clone());
        TestHost {
            network: Rc::clone(network),
            node,
            cores: None,
            control: Cell::new(false),
            fs,
        }
    }

    fn manifest_written(network: &Network) -> bool {
        let disks = network.disks.borrow();
        let manifest = Path::new("/data/db").join("MANIFEST");
        disks.iter().all(|fs| fs.durable(&manifest).is_some())
    }
}

impl Host for TestHost {
    type Fs = SimFs;
    type Listener = MemoryListener;

    fn fs(&self) -> SimFs {
        self.fs.clone()
    }

    fn dialer(&self) -> Rc<dyn Dialer> {
        Rc::clone(&self.network) as Rc<dyn Dialer>
    }

    fn bind(
        &self,
        name: &str,
        bind_address: &str,
        count: NonZeroUsize,
    ) -> Result<Vec<MemoryListener>, grpc_server::StartError> {
        if bind_address.starts_with("refused") {
            return Err(grpc_server::StartError {
                name: name.to_owned(),
                bind_address: bind_address.to_owned(),
                source: io::Error::from(io::ErrorKind::AddrInUse),
            });
        }
        Ok(self.network.bind(bind_address, count))
    }

    fn runtime(&self) -> Runtime {
        match &self.cores {
            Some(cores) if self.control.replace(true) => cores.runtime(),
            _ => self.node.runtime(),
        }
    }
}
