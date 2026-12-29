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

use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use compio_tls::rustls::pki_types::ServerName;
use compio_tls::rustls::{ClientConnection, StreamOwned};
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;

use super::*;
use crate::meters::METER_NAME;
use crate::{Unit, labels_for_shard, new_bytes_histogram, new_count_histogram};
use oxia_tls::TlsOptions;
use oxia_tls::tests::{Authority, TempDir};

/// The loopback, on a port that the system picks.
const LOCALHOST: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

/// The metrics of Go's exporter, as Go 0.18's data server serves them, for the
/// same metrics recorded the same way: testdata/metric/metrics/go-metrics.txt,
/// with Go's unit `count`, which the official exporter leaves out, in the name.
/// The samples are the same as Prometheus keeps them: the text differs only in
/// the labels with an empty value, the scope's version and schema, which
/// Prometheus drops, the order of the labels, and the bounds of the buckets,
/// written as Rust writes a float, `1000000` where Go writes `1e+06`.
#[test]
fn test_gather_matches_go() {
    let shard = labels_for_shard("default", 3);
    let meter = meter_provider().meter(METER_NAME);
    let counter = |name: &'static str, description: &'static str, unit: Unit| {
        meter
            .u64_counter(name)
            .with_description(description)
            .with_unit(unit.0)
            .build()
    };
    counter("oxia_server_wal_append", "bytes appended", Unit::BYTES).add(10, &shard);
    counter("oxia_server_wal_trim_count", "trims", Unit::NONE).add(1, &shard);
    counter("oxia_server_db_puts_count", "puts", Unit::NONE).add(1, &shard);
    meter
        .i64_up_down_counter("oxia_server_leaders_count")
        .with_description("leaders")
        .build()
        .add(1, &[]);
    let _entries = meter
        .i64_observable_gauge("oxia_server_wal_entries_count")
        .with_description("entries")
        .with_callback({
            let shard = shard.clone();
            move |observer| observer.observe(7, &shard)
        })
        .build();
    meter
        .i64_gauge("oxia_dataserver_db_checksum_count")
        .with_description("checksum")
        .build()
        .record(123, &shard);
    // A latency as Go records it, in milliseconds, which Oxia's aren't (D47):
    // through the SDK, for the text format of a histogram of f64
    meter
        .f64_histogram("oxia_server_wal_append_latency")
        .with_description("lat")
        .with_unit("ms")
        .with_boundaries(vec![
            0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0, 2000.0,
            5000.0, 10000.0, 20000.0, 50000.0,
        ])
        .build()
        .record(0.0, &shard);
    new_bytes_histogram("oxia_server_kv_batch_size", "size", &shard).record(100);
    new_count_histogram("oxia_server_kv_batch_count", "count", &shard).record(3);
    let build = [
        KeyValue::new("commit", "unknown"),
        KeyValue::new("go_version", "go1.27.0"),
        KeyValue::new("version", "1.2.3"),
    ];
    let _build = meter
        .i64_observable_gauge("oxia_build_info")
        .with_description("The build of the running oxia binary")
        .with_callback(move |observer| observer.observe(1, &build))
        .build();

    let text = gather();

    let actual = samples(&text);
    for sample in samples(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/testdata/metric/metrics/go-metrics.txt"
    ))) {
        assert!(actual.contains(&sample), "missing {sample:?} in:\n{text}");
    }
    let target = text
        .lines()
        .find(|line| line.starts_with("target_info{"))
        .unwrap();
    assert!(
        target.contains("telemetry_sdk_language=\"rust\""),
        "{target}"
    );
    assert!(
        target.contains("service_name=\"unknown_service:"),
        "{target}"
    );
    assert!(text.contains("# HELP target_info Target metadata\n# TYPE target_info gauge\n"));
}

/// The series of a family are in the order of their labels' values, as
/// client_golang gives them, whatever the order they were recorded in.
#[test]
fn test_gather_orders_the_series_of_a_family() {
    let counter = meter_provider()
        .meter(METER_NAME)
        .u64_counter("oxia_test_ordered")
        .build();
    counter.add(1, &labels_for_shard("default", 2));
    counter.add(1, &labels_for_shard("default", 1));

    let text = gather();

    let first = text
        .find("oxia_test_ordered_total{oxia_namespace=\"default\",shard=\"1\",")
        .unwrap();
    let second = text
        .find("oxia_test_ordered_total{oxia_namespace=\"default\",shard=\"2\",")
        .unwrap();
    assert!(first < second, "{text}");
}

#[test]
fn test_gather_writes_the_help_of_a_family_without_description() {
    meter_provider()
        .meter(METER_NAME)
        .u64_counter("oxia_test_undescribed")
        .build()
        .add(1, &[]);

    let text = gather();

    assert!(
        text.contains(
            "# HELP oxia_test_undescribed_total \n# TYPE oxia_test_undescribed_total counter\n"
        ),
        "{text}"
    );
}

#[test]
fn test_no_cardinality_limit() {
    let counter = meter_provider()
        .meter("oxia-test")
        .u64_counter("oxia_test_cardinality")
        .build();
    for shard in 0..2500 {
        counter.add(1, &[KeyValue::new("shard", shard)]);
    }

    let text = gather();

    let series = text
        .lines()
        .filter(|line| line.starts_with("oxia_test_cardinality_total{"))
        .collect::<Vec<_>>();
    assert_eq!(series.len(), 2500);
    assert!(
        series
            .iter()
            .all(|line| !line.contains("otel_metric_overflow")),
        "{text}"
    );
}

/// An executable whose name isn't UTF-8 names the service after it all the
/// same, as Go does: in a process of its own, of a link to the test binary
/// under such a name. Only on Linux: macOS's APFS refuses a file name that
/// isn't UTF-8, so no executable there has one.
#[cfg(target_os = "linux")]
#[test]
fn test_gather_names_the_service_after_an_executable_not_in_utf8() {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::process::CommandExt;

    struct RemoveOnDrop(std::path::PathBuf);

    impl Drop for RemoveOnDrop {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    const CHILD: &str = "OXIA_TEST_CHILD";
    if let Some(parent) = std::env::var_os(CHILD) {
        let target = gather()
            .lines()
            .find(|line| line.starts_with("target_info{"))
            .unwrap()
            .to_owned();
        let expected = format!(
            "service_name=\"unknown_service:oxia-\u{fffd}-{}\"",
            parent.to_str().unwrap()
        );
        assert!(target.contains(&expected), "{target}");
        return;
    }
    let pid = std::process::id().to_string();
    let mut file_name = b"oxia-\xff-".to_vec();
    file_name.extend_from_slice(pid.as_bytes());
    let exe = std::env::current_exe().unwrap();
    let link = RemoveOnDrop(exe.with_file_name(std::ffi::OsStr::from_bytes(&file_name)));
    let _ = std::fs::remove_file(&link.0);
    std::fs::hard_link(&exe, &link.0).unwrap();
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_gather_names_the_service_after_an_executable_not_in_utf8");
    let output = std::process::Command::new(&link.0)
        .arg0("oxia-test")
        .args([name.as_str(), "--exact"])
        .env(CHILD, &pid)
        .env_remove("OTEL_SERVICE_NAME")
        .env_remove("OTEL_RESOURCE_ATTRIBUTES")
        .output();
    drop(link);
    let output = output.unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

#[compio::test]
async fn test_prometheus_metrics() {
    let metrics = start(LOCALHOST, None).await.unwrap();
    let port = metrics.port();

    let response = get(port, "/metrics");
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    assert!(response.contains("content-type: text/plain; version=0.0.4; charset=utf-8\r\n"));
    let body = response.split_once("\r\n\r\n").unwrap().1;
    assert_eq!(&body[..7], "# HELP ");
    let response = get(port, "/other");
    assert!(
        response.starts_with("HTTP/1.1 404 Not Found\r\n"),
        "{response}"
    );
    assert!(response.ends_with("404 page not found\n"), "{response}");
    let mut kept = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let response = exchange_kept_alive(&mut kept, "/metrics");
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");

    close(metrics).await;

    assert_closed(&mut kept);
}

#[compio::test]
async fn test_start_serves_metrics_over_tls() {
    let dir = TempDir::new("metrics-tls");
    let authority = Authority::new("ca");
    let tls = server_tls(&dir, &authority);
    let metrics = start(LOCALHOST, tls).await.unwrap();

    let mut stream = connect_tls(&dir, &authority, metrics.port(), &[b"h2", b"http/1.1"]);
    let response = exchange(&mut stream, "/metrics");

    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    close(metrics).await;
}

#[compio::test]
async fn test_start_returns_listen_error() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap();

    let error = start(address, None).await.unwrap_err();

    assert_eq!(error.address, address);
    assert_eq!(error.source.kind(), io::ErrorKind::AddrInUse);
    assert!(
        error.to_string().starts_with(&format!(
            "failed to start the metrics server on {address}: "
        )),
        "{error}"
    );
}

/// Another server that shares its port with others, as with `SO_REUSEPORT`,
/// has the port nonetheless.
#[compio::test]
async fn test_start_fails_on_a_shared_port() {
    let taken = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    taken.set_reuse_port(true).unwrap();
    taken.bind(&LOCALHOST.into()).unwrap();
    taken.listen(1).unwrap();
    let address = taken.local_addr().unwrap().as_socket().unwrap();

    let error = start(address, None).await.unwrap_err();

    assert_eq!(error.source.kind(), io::ErrorKind::AddrInUse);
}

/// The wildcard address takes IPv4's clients, whatever the system's default,
/// and the connections have the keep-alive of Go's.
#[test]
fn test_listen_has_the_options_of_go() {
    // A port that is free on IPv4 too: the one that macOS picks for IPv6's wildcard may be another
    // program's there, which would get the client
    let free = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    free.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)).into())
        .unwrap();
    let port = free.local_addr().unwrap().as_socket().unwrap().port();
    drop(free);
    let socket = listen(SocketAddr::from((Ipv6Addr::UNSPECIFIED, port))).unwrap();
    let _client = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();

    let connection = Socket::from(socket.accept().unwrap().0);

    assert!(connection.keepalive().unwrap());
    let socket = Socket::from(socket);
    assert!(!socket.only_v6().unwrap());
    // The connections take these on Linux, and have the system's on macOS
    let time = socket.tcp_keepalive_time().unwrap();
    let interval = socket.tcp_keepalive_interval().unwrap();
    assert_eq!((time, interval), (TCP_KEEPALIVE_TIME, TCP_KEEPALIVE_TIME));
    let retries = socket.tcp_keepalive_retries().unwrap();
    assert_eq!(retries, TCP_KEEPALIVE_RETRIES);
}

/// Any method is answered as `GET` is, `HEAD` without the body, and the query
/// is left out of the path.
#[compio::test]
async fn test_start_answers_any_method() {
    let metrics = start(LOCALHOST, None).await.unwrap();
    let send = |request: &str| {
        let mut stream = TcpStream::connect(("127.0.0.1", metrics.port())).unwrap();
        send(&mut stream, request)
    };

    let head = send("HEAD /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    let post = send(
        "POST /metrics?a=b HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Length: 4\r\n\r\nbody",
    );
    let padding = "a".repeat(60 << 10);
    let large = send(&format!(
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nPadding: {padding}\r\n\r\n"
    ));

    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    assert!(head.contains(&format!("content-type: {TEXT_CONTENT_TYPE}\r\n")));
    assert!(head.contains("content-length: "), "{head}");
    assert!(!head.contains("content-length: 0\r\n"), "{head}");
    assert!(head.ends_with("\r\n\r\n"), "{head}");
    assert!(post.starts_with("HTTP/1.1 200 OK\r\n"), "{post}");
    assert!(post.contains("\r\n\r\n# HELP "), "{post}");
    assert!(large.starts_with("HTTP/1.1 200 OK\r\n"), "{large}");
}

/// The close waits for no client: neither one that has sent nothing, nor one
/// that doesn't read its answers. The drop closes too, here over TLS.
#[compio::test]
async fn test_close_does_not_wait_for_connections() {
    let dir = TempDir::new("metrics-close");
    let authority = Authority::new("ca");
    let plain = start(LOCALHOST, None).await.unwrap();
    let tls = start(LOCALHOST, server_tls(&dir, &authority))
        .await
        .unwrap();
    let (port, tls_port) = (plain.port(), tls.port());
    let mut idle = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let mut idle_tls = TcpStream::connect(("127.0.0.1", tls_port)).unwrap();
    let unread = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let unread = within("the requests of the client that reads nothing", move || {
        fill_with_requests(unread)
    });
    // The server has accepted them all once it has answered a later one
    let response = within("a scrape beside them", move || get(port, "/metrics"));
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");

    close(plain).await;
    drop(tls);

    within("the end of the idle connection", move || {
        assert_closed(&mut idle);
    });
    within("the end of the idle connection over TLS", move || {
        assert_closed(&mut idle_tls);
    });
    within("the refusal of a new connection", move || {
        TcpStream::connect(("127.0.0.1", port)).unwrap_err()
    });
    drop(unread);
}

/// A connection that doesn't speak HTTP, or TLS on a port of TLS, is closed,
/// and the port serves the next ones.
#[compio::test]
async fn test_start_closes_connections_in_error() {
    let metrics = start(LOCALHOST, None).await.unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", metrics.port())).unwrap();
    let response = send(&mut stream, "garbage\r\n\r\n");
    assert!(
        response.starts_with("HTTP/1.1 400 Bad Request\r\n"),
        "{response}"
    );
    assert!(get(metrics.port(), "/metrics").starts_with("HTTP/1.1 200 OK\r\n"));
    close(metrics).await;

    let dir = TempDir::new("metrics-tls-errors");
    let authority = Authority::new("ca");
    let tls = server_tls(&dir, &authority);
    let metrics = start(LOCALHOST, tls).await.unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", metrics.port())).unwrap();
    stream.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
    // An alert of TLS, at most
    let mut answer = Vec::new();
    let _ = stream.read_to_end(&mut answer);
    assert!(!answer.starts_with(b"HTTP"), "{answer:?}");
    let mut stream = connect_tls(&dir, &authority, metrics.port(), &[b"http/1.1"]);
    let response = exchange(&mut stream, "/metrics");
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    close(metrics).await;
}

/// When the files run out, the metrics don't start, an accept that fails is
/// retried until a file is free, as Go's `http.Server.Serve` does, and a server
/// closes while its accepts fail: in a process of its own, whose logs the test
/// reads and whose files the test runs out of, with the sockets of its clients
/// open before. io_uring
/// takes the limit of files of an accept when the accept starts: the servers
/// start under the lowered limit.
#[cfg(target_os = "linux")]
#[compio::test]
async fn test_start_and_accept_when_the_files_run_out() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    use socket2::{Domain, Socket, Type};

    if run_alone("test_start_and_accept_when_the_files_run_out") {
        return;
    }
    // Its files are open before they run out
    let logs = Logs::of_the_process();
    let limit = getrlimit(Resource::Nofile);
    let lowered = Rlimit {
        current: Some(64),
        maximum: limit.maximum,
    };
    setrlimit(Resource::Nofile, lowered).unwrap();
    let metrics = PrometheusMetrics::start(LOCALHOST, None).await.unwrap();
    let client = || Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    let (stream, waiting) = (client(), client());
    let mut files = Vec::new();
    while let Ok(file) = std::fs::File::open("/dev/null") {
        files.push(file);
    }

    let error = PrometheusMetrics::start(LOCALHOST, None).await.unwrap_err();
    assert_eq!(error.source.raw_os_error(), Some(libc::EMFILE), "{error}");

    // Until there are enough: those that bind the port may be too few to serve
    let stopped = loop {
        files.pop().expect("checked: it started with more files");
        if let Ok(stopped) = PrometheusMetrics::start(LOCALHOST, None).await {
            break stopped;
        }
    };
    while let Ok(file) = std::fs::File::open("/dev/null") {
        files.push(file);
    }

    let address = |port| SocketAddr::from(([127, 0, 0, 1], port)).into();
    stream.connect(&address(metrics.port())).unwrap();
    waiting.connect(&address(stopped.port())).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    stopped.close().await;
    drop(files);
    let response = exchange(&mut TcpStream::from(stream), "/metrics");
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    let logs = logs.text();
    assert!(logs.contains("accept failed, retrying"), "{logs}");
    metrics.close().await;
}

/// A sample's name, labels and value, or a `# HELP` or `# TYPE` line.
type Sample = (String, Vec<(String, String)>, f64);

/// The lines of `text` as Prometheus keeps them: a sample as its name, its
/// labels sorted and without those with an empty value, the bound of a bucket
/// and the value as floats; a `# HELP` or `# TYPE` as it is.
fn samples(text: &str) -> Vec<Sample> {
    text.lines()
        .map(|line| {
            if line.starts_with('#') {
                return (line.to_owned(), Vec::new(), 0.0);
            }
            let (series, value) = line.rsplit_once(' ').unwrap();
            let (name, labels) = series.split_once('{').unwrap_or((series, "}"));
            let mut labels: Vec<_> = labels
                .trim_end_matches('}')
                .split("\",")
                .filter_map(|label| label.split_once("=\""))
                .map(|(name, value)| (name, value.trim_end_matches('"')))
                .filter(|(_, value)| !value.is_empty())
                .map(|(name, value)| match name {
                    "le" => (name.to_owned(), value.parse::<f64>().unwrap().to_string()),
                    _ => (name.to_owned(), value.to_owned()),
                })
                .collect();
            labels.sort();
            (name.to_owned(), labels, value.parse().unwrap())
        })
        .collect()
}

fn server_tls(dir: &TempDir, authority: &Authority) -> Option<Arc<ServerConfig>> {
    let (cert, key) = authority.issue("localhost", &["localhost"]);
    let options = TlsOptions {
        cert_file: dir.write("cert.pem", &cert),
        key_file: dir.write("key.pem", &key),
        ..TlsOptions::default()
    };
    options.try_into_server_tls_conf().unwrap()
}

fn connect_tls(
    dir: &TempDir,
    authority: &Authority,
    port: u16,
    alpn: &[&[u8]],
) -> StreamOwned<ClientConnection, TcpStream> {
    let client = TlsOptions {
        enabled: Some(true),
        trusted_ca_file: dir.write("ca.pem", &authority.pem),
        server_name: "localhost".to_owned(),
        ..TlsOptions::default()
    };
    let client = client.try_into_client_tls_conf().unwrap().unwrap();
    let mut config = (*client.config).clone();
    config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
    let connection =
        ClientConnection::new(Arc::new(config), ServerName::try_from("localhost").unwrap())
            .unwrap();
    let tcp = TcpStream::connect(("127.0.0.1", port)).unwrap();
    StreamOwned::new(connection, tcp)
}

fn get(port: u16, path: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    exchange(&mut stream, path)
}

fn exchange(stream: &mut (impl Read + Write), path: &str) -> String {
    send(
        stream,
        &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
}

/// The answers to `request`, until the server closes the connection.
fn send(stream: &mut (impl Read + Write), request: &str) -> String {
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = Vec::new();
    let _ = stream.read_to_end(&mut response);
    String::from_utf8(response).unwrap()
}

fn exchange_kept_alive(stream: &mut TcpStream, path: &str) -> String {
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = Vec::new();
    let mut byte = [0; 1];
    while !response.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).unwrap();
        response.push(byte[0]);
    }
    let head = String::from_utf8(response.clone()).unwrap();
    let length = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    let mut body = vec![0; length];
    stream.read_exact(&mut body).unwrap();
    response.extend(body);
    String::from_utf8(response).unwrap()
}

/// [`PrometheusMetrics::start`].
async fn start(
    address: SocketAddr,
    tls: Option<Arc<ServerConfig>>,
) -> Result<PrometheusMetrics, StartError> {
    PrometheusMetrics::start(address, tls).await
}

/// [`PrometheusMetrics::close`]. A close that hangs fails the test.
async fn close(metrics: PrometheusMetrics) {
    let closed = oxia_rt::timeout(Duration::from_secs(30), metrics.close());
    closed.await.expect("the close hangs");
}

/// Sends requests on `stream` and reads no answer, until the server, whose
/// answers fill the connection, takes no more requests.
fn fill_with_requests(mut stream: TcpStream) -> TcpStream {
    let requests = "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n".repeat(1_000);
    stream
        .set_write_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let error = loop {
        if let Err(error) = stream.write_all(requests.as_bytes()) {
            break error;
        }
    };
    // Which one depends on the system
    let timed_out = [io::ErrorKind::WouldBlock, io::ErrorKind::TimedOut];
    assert!(timed_out.contains(&error.kind()), "{error}");
    stream
}

/// The output of `run`, on a thread of its own: a `step` of a test that hangs
/// fails it, with its name.
fn within<T: Send + 'static>(step: &str, run: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, ended) = mpsc::channel();
    thread::spawn(move || done.send(run()));
    match ended.recv_timeout(Duration::from_secs(30)) {
        Ok(output) => output,
        Err(error) => panic!("{step}: {error}"),
    }
}

fn assert_closed(stream: &mut TcpStream) {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut rest = Vec::new();
    match stream.read_to_end(&mut rest) {
        Ok(_) => {}
        Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionReset),
    }
}

/// Runs `test` in a process of its own, and checks that it passes: true in
/// this process, false in the child, which runs the test.
#[cfg(target_os = "linux")]
fn run_alone(test: &str) -> bool {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return false;
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::{test}");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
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

#[cfg(target_os = "linux")]
#[derive(Clone, Default)]
struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

#[cfg(target_os = "linux")]
impl Logs {
    /// The logs of every thread of the process, from the debug level, for a
    /// test that runs in a process of its own ([`run_alone`]): the servers log
    /// from threads of their own.
    fn of_the_process() -> Logs {
        let logs = Logs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer({
                let logs = logs.clone();
                move || logs.clone()
            })
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
        logs
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

#[cfg(target_os = "linux")]
impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
