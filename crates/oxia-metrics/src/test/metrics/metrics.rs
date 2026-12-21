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
use std::net::TcpStream;
use std::time::Duration;

use compio_tls::rustls::pki_types::ServerName;
use compio_tls::rustls::{ClientConnection, StreamOwned};
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;

use oxia_rt::dst;

use super::*;
use crate::{METER_NAME, Unit, labels_for_shard, new_bytes_histogram, new_count_histogram};
use oxia_http::http1;
use oxia_tls::TlsOptions;
use oxia_tls::tests::{Authority, TempDir};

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

#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_prometheus_metrics() {
    let metrics = PrometheusMetrics::start("localhost:0", None).unwrap();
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

    metrics.close();

    assert_closed(&mut kept);
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_start_serves_metrics_over_tls() {
    let dir = TempDir::new("metrics-tls");
    let authority = Authority::new("ca");
    let tls = server_tls(&dir, &authority);
    let metrics = PrometheusMetrics::start("127.0.0.1:0", tls).unwrap();

    let mut stream = connect_tls(&dir, &authority, metrics.port(), &[b"h2", b"http/1.1"]);
    let response = exchange(&mut stream, "/metrics");

    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    metrics.close();
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_start_returns_listen_error() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();

    let error = PrometheusMetrics::start(&address, None).unwrap_err();

    assert_eq!(error.bind_address, address);
    assert_eq!(error.source.kind(), io::ErrorKind::AddrInUse);
    assert!(
        error.to_string().starts_with(&format!(
            "failed to start the metrics server on {address}: "
        )),
        "{error}"
    );
}

/// A connection that doesn't speak HTTP, or TLS on a port of TLS, is closed,
/// and the port serves the next ones: in a process of its own, whose logs the
/// test reads, to wait for the server to be done with each connection.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_start_closes_connections_in_error() {
    if run_alone("test_start_closes_connections_in_error") {
        return;
    }
    let logs = Logs::of_the_process();
    let metrics = PrometheusMetrics::start("127.0.0.1:0", None).unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", metrics.port())).unwrap();
    stream.write_all(b"garbage\r\n\r\n").unwrap();
    logs.wait_for_failure(stream.local_addr().unwrap());
    assert!(get(metrics.port(), "/metrics").starts_with("HTTP/1.1 200 OK\r\n"));
    metrics.close();

    let dir = TempDir::new("metrics-tls-errors");
    let authority = Authority::new("ca");
    let tls = server_tls(&dir, &authority);
    let metrics = PrometheusMetrics::start("127.0.0.1:0", tls).unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", metrics.port())).unwrap();
    let response = exchange(&mut stream, "/metrics");
    assert!(!response.starts_with("HTTP/1.1 200 OK"), "{response}");
    logs.wait_for_failure(stream.local_addr().unwrap());
    let mut stream = connect_tls(&dir, &authority, metrics.port(), &[b"http/1.1"]);
    stream.write_all(b"garbage\r\n\r\n").unwrap();
    stream.flush().unwrap();
    logs.wait_for_failure(stream.sock.local_addr().unwrap());
    metrics.close();
}

/// An accept that fails for good stops the serving, which logs it: here on a
/// socket that doesn't listen.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: real compio, on the system's sockets")]
fn test_accept_loop_stops_when_an_accept_fails_for_good() {
    logging(|| {
        Runtime::block_on_compio(async |runtime| {
            let socket =
                socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
            let address = SocketAddr::from(([127, 0, 0, 1], 0));
            socket.bind(&address.into()).unwrap();
            let listener = TcpListener::from_std(socket.into()).unwrap();
            let (_stop, stopped) = oneshot::channel();
            accept_loop(&runtime, &listener, None, stopped).await;
        })
        .unwrap();
    });
}

/// When the files run out, the metrics don't start, an accept that fails is
/// retried until a file is free, as Go's `http.Server.Serve` does, with a
/// warning, and a server closes while its accepts fail: in a process of its
/// own, whose logs the test reads and whose files
/// the test runs out of, with the sockets of its clients open before. io_uring
/// takes the limit of files of an accept when the accept starts: the servers
/// start under the lowered limit.
#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_start_and_accept_when_the_files_run_out() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    use socket2::{Domain, Socket, Type};

    if run_alone("test_start_and_accept_when_the_files_run_out") {
        return;
    }
    let logs = Logs::of_the_process();
    let limit = getrlimit(Resource::Nofile);
    let lowered = Rlimit {
        current: Some(64),
        maximum: limit.maximum,
    };
    setrlimit(Resource::Nofile, lowered).unwrap();
    let metrics = PrometheusMetrics::start("127.0.0.1:0", None).unwrap();
    let stopped = PrometheusMetrics::start("127.0.0.1:0", None).unwrap();
    let client = || Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    let (stream, waiting) = (client(), client());
    let mut files = Vec::new();
    while let Ok(file) = std::fs::File::open("/dev/null") {
        files.push(file);
    }

    let error = PrometheusMetrics::start("127.0.0.1:0", None).unwrap_err();
    assert_eq!(error.source.raw_os_error(), Some(libc::EMFILE), "{error}");

    let address = |port| SocketAddr::from(([127, 0, 0, 1], port)).into();
    stream.connect(&address(metrics.port())).unwrap();
    waiting.connect(&address(stopped.port())).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    stopped.close();
    drop(files);
    let response = exchange(&mut TcpStream::from(stream), "/metrics");
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    let logs = logs.text();
    assert!(logs.contains("Accept failed, retrying"), "{logs}");
    assert!(logs.contains("delay="), "{logs}");
    metrics.close();
}

/// The accept loop serves the metrics on `/metrics`, and a 404 on any other
/// path, over compio's sockets: in the simulated build, over compio-sim's
/// network. The metrics are asked with `HEAD`: their body, which reads the
/// real process, differs between the runs of a seed.
#[test]
fn test_accept_loop_serves_metrics() {
    dst::test_allowing(PROCFS, |runtime| async move {
        let (port, stop, serving) = serve_on_listener(&runtime, None).await;

        let stream = compio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let metrics = head(TcpIo::new(stream)).await;
        let stream = compio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let other = http1::get(TcpIo::new(stream), "localhost", "/other", "*/*", 64).await;

        assert_metrics_head(&metrics);
        let other = other.unwrap_err();
        assert!(
            matches!(other, http1::Error::UnexpectedStatus(StatusCode::NOT_FOUND)),
            "{other}"
        );
        drop(stop);
        serving.await;
    });
}

/// The accept loop serves the metrics over TLS, with HTTP/1.1 as ALPN's
/// protocol: in the simulated build, over compio-sim's network.
#[test]
fn test_accept_loop_serves_metrics_over_tls() {
    dst::test_allowing(PROCFS, |runtime| async move {
        let dir = TempDir::new("metrics-accept-tls");
        let authority = Authority::new("ca");
        let tls = server_tls(&dir, &authority).unwrap();
        let mut acceptor = (*tls).clone();
        acceptor.alpn_protocols = vec![b"http/1.1".to_vec()];
        let acceptor = TlsAcceptor::from(Arc::new(acceptor));
        let (port, stop, serving) = serve_on_listener(&runtime, Some(acceptor)).await;
        let client = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: dir.write("ca.pem", &authority.pem),
            ..TlsOptions::default()
        };
        let mut client = (*client.try_into_client_tls_conf().unwrap().unwrap().config).clone();
        client.alpn_protocols = vec![b"http/1.1".to_vec()];
        let client = Arc::new(client);
        let stream = compio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let stream = compio_tls::TlsConnector::from(client)
            .connect("localhost", stream)
            .await
            .unwrap();

        let metrics = head(TlsIo::new(stream)).await;

        assert_metrics_head(&metrics);
        drop(stop);
        serving.await;
    });
}

/// The head of the answer to `HEAD /metrics` on `io`.
async fn head<I: futures_io::AsyncRead + futures_io::AsyncWrite + Unpin>(io: I) -> String {
    let mut connection = http1::Connection::new(io);
    let request = b"HEAD /metrics HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n";
    connection.write_all(request).await.unwrap();
    while connection.fill().await.unwrap() {}
    String::from_utf8(connection.buffered().to_vec()).unwrap()
}

fn assert_metrics_head(head: &str) {
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    assert!(
        head.contains(&format!("content-type: {TEXT_CONTENT_TYPE}\r\n")),
        "{head}"
    );
    assert!(head.ends_with("connection: close\r\n\r\n"), "{head}");
    assert!(!head.contains("content-length: 0\r\n"), "{head}");
}

/// What compio-sim lets the tests of the server call on the real machine: the
/// process metrics read procfs, and the key pairs of TLS are files.
const PROCFS: &[&str] = &["open", "stat", "mkdir", "read", "write", "unlink", "rename"];

/// Serves the metrics with [`accept_loop`] on a listener of compio's: its port,
/// the sender that stops it, and the serving.
async fn serve_on_listener(
    runtime: &Runtime,
    tls: Option<TlsAcceptor>,
) -> (u16, oneshot::Sender<Infallible>, oxia_rt::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopped) = oneshot::channel();
    let serving = runtime.spawn({
        let runtime = runtime.clone();
        async move { accept_loop(&runtime, &listener, tls, stopped).await }
    });
    (port, stop, serving)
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
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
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

#[derive(Clone, Default)]
struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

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

    fn wait_for_failure(&self, peer: SocketAddr) {
        let failure = format!("Failed to serve a connection of the metrics peer={peer} ");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let logs = self.text();
            if logs.contains(&failure) {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "{logs}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Runs `run` with a subscriber that takes every log and drops it, so that the
/// fields of the logs are evaluated.
fn logging<T>(run: impl FnOnce() -> T) -> T {
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(std::io::sink)
        .finish();
    tracing::subscriber::with_default(subscriber, run)
}
