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

use super::*;

pub(super) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
pub(super) const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
pub(super) const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
pub(super) const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
pub(super) const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
pub(super) const PUSH_SHARD_ASSIGNMENTS: &str =
    "/replication.OxiaCoordination/PushShardAssignments";
pub(super) const WATCH: &str = "/grpc.health.v1.Health/Watch";
pub(super) const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";
pub(super) const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
pub(super) const CREATE_SESSION: &str = "/io.oxia.proto.v1.OxiaClient/CreateSession";
pub(super) const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";
pub(super) const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
pub(super) const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
pub(super) const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";

/// The features that the terms of a split pin, and that its servers support.
pub(super) const SPLIT_FEATURES: [Feature; 2] = [
    Feature::FEATURE_DB_CHECKSUM,
    Feature::FEATURE_SPLIT_DEFERRED_FILTER,
];
pub(super) const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

/// The id of the instance that the tests bind the servers to, as a call of the
/// cluster carries it.
pub(super) const INSTANCE: [(&str, &str); 1] = [("instance-id", "cluster-a")];

/// The options of a server of `cores` on ports that the system picks, with its
/// database in `dir`, and its WAL in a directory of it.
pub(super) fn options(cores: usize, dir: &DataDir) -> Options {
    let mut options = Options::default();
    options.server.cores = cores;
    options.server.public.bind_address = "127.0.0.1:0".to_owned();
    options.server.internal.bind_address = "127.0.0.1:0".to_owned();
    options.storage.database.dir.clone_from(&dir.0);
    options.storage.wal.dir = dir.0.join("wal");
    options.observability.metric.bind_address = "127.0.0.1:0".to_owned();
    options
}

/// What makes shards that hold each call that they get, and tell `held` of
/// it. Their close waits at `barrier` twice, for the test to see it and then
/// to let it go on, and ends the calls that they hold.
pub(super) fn holding_calls(
    held: UnboundedSender<i64>,
    barrier: Arc<Barrier>,
) -> impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static {
    let calls = Rc::new(RefCell::new(Vec::<ShardEnd>::new()));
    let hold = Rc::clone(&calls);
    let serve = move |shard: Rc<FakeShard>, end| {
        hold.borrow_mut().push(end);
        held.send(shard.id).unwrap();
    };
    serving_and_closing(serve, move |_| {
        let (calls, barrier) = (Rc::clone(&calls), Arc::clone(&barrier));
        Box::pin(async move {
            barrier.wait().await;
            barrier.wait().await;
            for end in calls.take() {
                end.close(closed_calls());
            }
        })
    })
}

/// What makes shards that keep each call that they get past their close, and
/// tell `held` of it: the call ends once `release` has a permit for it.
pub(super) fn keeping_calls(
    held: UnboundedSender<()>,
    release: Arc<Semaphore>,
) -> impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static {
    let runtime = Runtime::compio();
    serving(move |_, end| {
        let release = Arc::clone(&release);
        let ended = async move {
            release.acquire().await.unwrap().forget();
            end.close(closed_calls());
        };
        runtime.spawn(ended).detach();
        held.send(()).unwrap();
    })
}

/// Tells its receiver once dropped.
pub(super) struct Dropped(pub(super) UnboundedSender<()>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.send(()).unwrap();
    }
}

/// The status that the shards of [`holding_calls`] and [`keeping_calls`] end
/// their calls with.
pub(super) fn closed_calls() -> Status {
    Status::new(Code::Unavailable, "the shard closed")
}

/// Writes the shard 0 of `namespace` of the server in `dir`, before it starts:
/// its log holds the writes of `entries`, of term 1, and its database applied
/// those up to `applied`, as a trimming of the log leaves them. Each write
/// puts `key-<offset>`. The server is bound to [`INSTANCE`].
pub(super) fn seed_shard(
    dir: &DataDir,
    namespace: &str,
    entries: RangeInclusive<i64>,
    applied: i64,
) {
    Runtime::block_on_compio(|runtime| async move {
        let mut manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
        manifest.set_instance_id("cluster-a").await.unwrap();
        let (db, wal) = open_shard(&runtime, dir, namespace, Encoder::Hierarchical).await;
        let mut previous_crc = Some(1);
        for offset in 0..=entries.end().max(&applied).to_owned() {
            let entry = write_entry(offset, puts(vec![put(format!("key-{offset}"), "value")]));
            if entries.contains(&offset) {
                previous_crc = Some(wal.append_async(&entry, previous_crc).await.unwrap());
            }
            if offset <= applied {
                let bytes = entry.encode_to_vec();
                let view = LogEntryView::decode_view(&bytes).unwrap();
                apply_log_entry(&db, &view, &mut NoOpCallback, &mut WriteResponse::default())
                    .await
                    .unwrap();
            }
        }
        wal.sync().await.unwrap();
        wal.close().await.unwrap();
        db.close().await.unwrap();
    })
    .unwrap();
}

/// Opens the database and the log of the shard 0 of `namespace` of the server
/// in `dir`, as the server does.
pub(super) async fn open_shard(
    runtime: &Runtime,
    dir: &DataDir,
    namespace: &str,
    encoder: Encoder,
) -> (Db<FileFs>, Rc<Wal<FileFs>>) {
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(FileFs, runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: dir.0.clone(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    );
    let db = Db::open(&kv_factory, namespace, 0, Some(encoder))
        .await
        .unwrap();
    let wal_factory = wal::Factory::new(
        FileFs,
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: dir.0.join("wal"),
            ..wal::FactoryOptions::default()
        },
    );
    let wal = wal_factory.new_wal(namespace, 0, NoTrimming).await.unwrap();
    (db, wal)
}

/// The commit offset of a log that the test writes, which nothing trims.
pub(super) struct NoTrimming;

impl CommitOffsetProvider for NoTrimming {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

/// Binds the server of `dir` to the instance of [`INSTANCE`], before it
/// starts, without any shard.
pub(super) fn bind_instance(dir: &DataDir) {
    Runtime::block_on_compio(|_| async {
        let mut manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
        manifest.set_instance_id("cluster-a").await.unwrap();
    })
    .unwrap();
}

/// The `NewTerm` of `shard` of the default namespace for `term`, which pins
/// [`SPLIT_FEATURES`] and the notifications, as the coordinator's split does.
pub(super) fn split_term(shard: i64, term: i64) -> NewTermRequest {
    NewTermRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        shard,
        term,
        options: NewTermOptions {
            enable_notifications: true,
            features: SPLIT_FEATURES.map(Into::into).to_vec(),
            ..NewTermOptions::default()
        }
        .into(),
        ..NewTermRequest::default()
    }
}

pub(super) fn hash_range(min: u32, max: u32) -> Int32HashRange {
    Int32HashRange {
        min_hash_inclusive: min,
        max_hash_inclusive: max,
        ..Int32HashRange::default()
    }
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

/// Calls `path` of the coordination service through `client` with `request`,
/// as the coordinator of [`INSTANCE`], and returns its answer, which must be
/// `Ok`.
pub(super) async fn coordinate<Res: Message + Default>(
    client: &Client,
    path: &str,
    request: &impl Message,
) -> Res {
    let (call, _send) = start(client, path, &INSTANCE, &[&request.encode_to_vec()]).await;
    let (messages, (code, message, _)) = answer(call).await;
    assert_eq!(code, "0", "{path}: {message}");
    Res::decode_from_slice(&messages[0]).unwrap()
}
/// The request of `NewTerm` for `shard`.
pub(super) fn new_term(shard: u8) -> [u8; 2] {
    [0x10, shard]
}

/// The message of the health service that says `status`.
pub(super) fn health(status: ServingStatus) -> Bytes {
    let response = HealthCheckResponse {
        status: status.into(),
        ..Default::default()
    };
    Bytes::from(response.encode_to_vec())
}

/// Binds the server of `client` to the instance of [`INSTANCE`].
pub(super) async fn bind(client: &Client) {
    let (call, _send) = start(client, HANDSHAKE, &[], &[b"\x0a\x09cluster-a"]).await;
    let (_, (code, ..)) = answer(call).await;
    assert_eq!(code, "0");
}

/// A client, on the runtime of the test, of the server on `port` of
/// 127.0.0.1.
pub(super) async fn connect(runtime: &Runtime, port: u16) -> Client {
    client_of(runtime, port)
}

/// The messages of a call, as they come.
pub(super) struct Messages(Response);

impl Messages {
    /// The messages of the answer to `call`.
    pub(super) async fn of(call: Response) -> Self {
        Messages(call)
    }

    /// The next message, or None once the call has no more.
    pub(super) async fn next(&mut self) -> Option<Bytes> {
        self.0.next().await
    }

    /// The code of the status that the call ends with, after its messages.
    pub(super) async fn end(self) -> String {
        self.0.end().await
    }
}

/// The response to a GET of `/metrics` on `port` of 127.0.0.1.
pub(super) fn get_metrics(port: u16) -> String {
    let mut stream = std::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
    let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    std::io::Write::write_all(&mut stream, request.as_bytes()).unwrap();
    let mut response = String::new();
    std::io::Read::read_to_string(&mut stream, &mut response).unwrap();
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
/// dropped.
pub(super) struct DataDir(pub(super) PathBuf, Option<OnDisk>);

impl DataDir {
    pub(super) fn new(name: &str) -> Self {
        let mut dir = Self::for_child(name);
        dir.1 = Some(OnDisk::new());
        dir
    }

    /// One for a process of the test, which has no store on disk in this one.
    pub(super) fn for_child(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("oxia-server-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        DataDir(dir, None)
    }
}

impl Drop for DataDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Lowers the limit of files of the process, and opens files until it may
/// open no more.
pub(super) fn exhaust_files() -> Vec<File> {
    let limit = getrlimit(Resource::Nofile);
    let lowered = Rlimit {
        current: Some(64),
        maximum: limit.maximum,
    };
    setrlimit(Resource::Nofile, lowered).unwrap();
    let mut files = Vec::new();
    loop {
        match File::open(Path::new("/dev/null")) {
            Ok(file) => files.push(file),
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(Errno::MFILE.raw_os_error()));
                return files;
            }
        }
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
/// a process of its own, and returns whether it did: false in that process,
/// which then runs the test.
/// A test that installs a process-wide subscriber, to read what the server's
/// own threads log, runs alone, so that no other test logs to it.
pub(crate) fn run_alone(module: &str, test: &str) -> bool {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return false;
    }
    let (_, module) = module.split_once("::").unwrap();
    let name = format!("{module}::{test}");
    let output = Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
    true
}

/// The logs of the process, which [`Logs::install`] collects from every
/// thread.
#[derive(Clone, Default)]
pub(crate) struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    /// Installs the process-wide subscriber that writes into these logs.
    pub(crate) fn install(&self, level: tracing::Level) {
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_ansi(false)
            .with_writer({
                let logs = self.clone();
                move || logs.clone()
            })
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    }

    pub(crate) fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

impl io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What a data slot of a test makes its shards with, and closes last.
pub(super) type Parts<N> = (N, Option<CloseShared>);

/// Starts a server with `options`, each of whose slots calls `new_shards`, with
/// its runtime, for what makes its shards, and what it closes last.
pub(super) fn start_slots<S: Shard, N: Fn(i64, Entry<S>) -> S + 'static>(
    mut options: Options,
    new_shards: impl Fn(&Runtime, &InstanceId, &Assignments) -> Parts<N> + Clone + Send + 'static,
) -> Result<Server, StartError> {
    options.fill_defaults();
    options.validate()?;
    let factories = (0..options.server.cores().get()).map(|_| {
        let new_shards = new_shards.clone();
        Box::new(
            move |runtime: &Runtime, instance_id: &InstanceId, assignments: &Assignments| {
                let (new_shard, close) = new_shards(runtime, instance_id, assignments);
                DpParts {
                    new_shard: Box::new(new_shard),
                    close,
                    lead: None,
                }
            },
        ) as Factory<S>
    });
    start_threads(options, None, factories.collect())
}

impl Server {
    /// As [`start_slots`], with nothing to close last.
    pub(super) fn start<S: Shard, N: Fn(i64, Entry<S>) -> S + 'static>(
        options: Options,
        new_shards: impl Fn(&Runtime) -> N + Clone + Send + 'static,
    ) -> Result<Server, StartError> {
        start_slots(options, move |runtime, _, _| (new_shards(runtime), None))
    }
}
