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

use compio_tls::rustls::pki_types::ServerName;
use compio_tls::rustls::{ClientConnection, StreamOwned};
use opentelemetry::metrics::MeterProvider;

use super::*;
use crate::metric::{METER_NAME, Unit, labels_for_shard, new_bytes_histogram, new_count_histogram};
use crate::security::TlsOptions;
use crate::security::tests::{Authority, TempDir};

/// The metrics of Go's exporter, as Go 0.18's data server serves them, for the
/// same metrics recorded the same way: testdata/go-metrics.txt.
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
    counter("oxia_server_wal_trim", "trims", Unit("count")).add(1, &shard);
    counter("oxia_server_db_puts", "puts", Unit("count")).add(1, &shard);
    meter
        .i64_up_down_counter("oxia_server_leaders_count")
        .with_description("leaders")
        .with_unit("count")
        .build()
        .add(1, &[]);
    let _entries = meter
        .i64_observable_gauge("oxia_server_wal_entries")
        .with_description("entries")
        .with_unit("count")
        .with_callback({
            let shard = shard.clone();
            move |observer| observer.observe(7, &shard)
        })
        .build();
    meter
        .i64_gauge("oxia_dataserver_db_checksum")
        .with_description("checksum")
        .with_unit("count")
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

    let expected = include_str!("testdata/go-metrics.txt");
    let mut lines = expected.lines().peekable();
    while let Some(line) = lines.next() {
        let family: Vec<&str> = std::iter::once(line)
            .chain(std::iter::from_fn(|| {
                lines.next_if(|line| !line.starts_with("# HELP"))
            }))
            .collect();
        let family = family.join("\n") + "\n";
        assert!(text.contains(&family), "missing:\n{family}\nin:\n{text}");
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
        .find("oxia_namespace=\"default\",shard=\"1\"} 1")
        .unwrap();
    let second = text
        .find("oxia_namespace=\"default\",shard=\"2\"} 1")
        .unwrap();
    assert!(first < second, "{text}");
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

    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let target = gather()
            .lines()
            .find(|line| line.starts_with("target_info{"))
            .unwrap()
            .to_owned();
        assert!(
            target.contains("service_name=\"unknown_service:oxia-\u{fffd}\""),
            "{target}"
        );
        return;
    }
    let exe = std::env::current_exe().unwrap();
    let link = exe.with_file_name(std::ffi::OsStr::from_bytes(b"oxia-\xff"));
    let _ = std::fs::remove_file(&link);
    std::fs::hard_link(&exe, &link).unwrap();
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_gather_names_the_service_after_an_executable_not_in_utf8");
    let output = std::process::Command::new(&link)
        .arg0("oxia-test")
        .args([name.as_str(), "--exact"])
        .env(CHILD, "1")
        .env_remove("OTEL_SERVICE_NAME")
        .env_remove("OTEL_RESOURCE_ATTRIBUTES")
        .output();
    std::fs::remove_file(&link).unwrap();
    let output = output.unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

#[test]
fn test_name_of() {
    let cases = [
        (
            "grpc_server_started_total",
            "1",
            "counter",
            false,
            "grpc_server_started_total",
        ),
        (
            "oxia_server_db_puts",
            "count",
            "counter",
            false,
            "oxia_server_db_puts_count_total",
        ),
        (
            "oxia_server_leaders_count",
            "count",
            "gauge",
            false,
            "oxia_server_leaders_count",
        ),
        (
            "oxia_server_wal_append",
            "By",
            "counter",
            false,
            "oxia_server_wal_append_bytes_total",
        ),
        ("latency", "ms", "histogram", false, "latency_milliseconds"),
        ("latency", "s", "histogram", false, "latency_seconds"),
        ("gauge", "1", "gauge", true, "gauge_ratio"),
        ("active", "1", "gauge", false, "active"),
        ("entries", "{entry}", "counter", false, "entries_total"),
        (
            "rate",
            "By/s",
            "counter",
            false,
            "rate_bytes_per_second_total",
        ),
        ("build_info", "", "gauge", true, "build_info"),
        ("dot.x", "", "counter", false, "dot_x_total"),
        ("1st", "", "gauge", true, "_1st"),
    ];
    for (name, unit, kind, gauge, expected) in cases {
        assert_eq!(
            name_of(name, unit, kind, gauge),
            expected,
            "{name} {unit} {kind}"
        );
    }
}

#[test]
fn test_format_float() {
    let cases = [
        (0.0, "0"),
        (1.0, "1"),
        (-3.0, "-3"),
        (0.1, "0.1"),
        (1.5, "1.5"),
        (100_000.0, "100000"),
        (1_000_000.0, "1e+06"),
        (1_048_576.0, "1.048576e+06"),
        (0.0001, "0.0001"),
        (0.00001, "1e-05"),
        (1e21, "1e+21"),
        (f64::INFINITY, "+Inf"),
        (f64::NEG_INFINITY, "-Inf"),
        (f64::NAN, "NaN"),
    ];
    for (value, expected) in cases {
        assert_eq!(format_float(value), expected, "{value}");
    }
}

#[test]
fn test_write_labels_escapes_values() {
    let mut text = String::new();
    let labels = [("a".to_owned(), "x\"y\\z\nw".to_owned())];

    write_labels(&mut text, &labels, Some("+Inf"));

    assert_eq!(text, "{a=\"x\\\"y\\\\z\\nw\",le=\"+Inf\"}");
}

#[test]
fn test_compare_labels() {
    let label = |name: &str, value: &str| (name.to_owned(), value.to_owned());
    let short = [label("b", "1")];
    let long = [label("a", "1"), label("c", "0")];

    assert_eq!(compare_labels(&short, &long), Ordering::Less);
    assert_eq!(compare_labels(&long, &short), Ordering::Greater);
    assert_eq!(compare_labels(&[label("a", "2")], &long), Ordering::Greater);
    assert_eq!(compare_labels(&long, &long), Ordering::Equal);
}
/// The units of UCUM that Go's exporter names with a word.
#[test]
fn test_unit_suffix() {
    let cases = [
        ("d", "days"),
        ("h", "hours"),
        ("min", "minutes"),
        ("us", "microseconds"),
        ("ns", "nanoseconds"),
        ("KiBy", "kibibytes"),
        ("MiBy", "mebibytes"),
        ("GiBy", "gibibytes"),
        ("TiBy", "tibibytes"),
        ("KBy", "kilobytes"),
        ("MBy", "megabytes"),
        ("GBy", "gigabytes"),
        ("TBy", "terabytes"),
        ("m", "meters"),
        ("V", "volts"),
        ("A", "amperes"),
        ("J", "joules"),
        ("W", "watts"),
        ("g", "grams"),
        ("Cel", "celsius"),
        ("Hz", "hertz"),
        ("%", "percent"),
        ("m/m", "meters_per_minute"),
        ("By/h", "bytes_per_hour"),
        ("By/d", "bytes_per_day"),
        ("By/w", "bytes_per_week"),
        ("By/mo", "bytes_per_month"),
        ("By/y", "bytes_per_year"),
        ("By/op", "bytes_per_op"),
        ("_/s", "per_second"),
        ("By/{request}", "bytes"),
    ];
    for (unit, expected) in cases {
        assert_eq!(unit_suffix(unit, false), expected, "{unit}");
    }
}

#[test]
fn test_sanitize_label() {
    assert_eq!(sanitize_label("shard.id"), "shard_id");
    assert_eq!(sanitize_label("1st"), "key_1st");
}

#[test]
fn test_write_labels_without_labels() {
    let mut text = String::new();
    write_labels(&mut text, &[], None);
    assert_eq!(text, "");
}

/// The reader of the provider passes its calls to the one that [`gather`]
/// collects through.
#[test]
fn test_shared_reader() {
    let reader = SharedReader(Arc::new(ManualReader::builder().build()));
    let provider = SdkMeterProvider::builder()
        .with_reader(SharedReader(Arc::clone(&reader.0)))
        .build();
    provider
        .meter("test")
        .u64_counter("counter")
        .build()
        .add(1, &[]);
    let mut metrics = ResourceMetrics::default();
    reader.collect(&mut metrics).unwrap();
    assert_eq!(metrics.scope_metrics().count(), 1);
    reader.force_flush().unwrap();
    reader
        .shutdown_with_timeout(Duration::from_secs(1))
        .unwrap();
    provider.shutdown().unwrap();
}

/// An exponential histogram, which Oxia doesn't record, is left out.
#[test]
fn test_add_metric_leaves_out_an_exponential_histogram() {
    use opentelemetry_sdk::metrics::Temporality;
    use opentelemetry_sdk::metrics::data::ExponentialHistogram;

    let now = std::time::SystemTime::now();
    let data = ExponentialHistogram::<f64>::new(Vec::new(), now, now, Temporality::Cumulative);
    let metric = Metric::new(
        "exponential".to_owned(),
        String::new(),
        String::new(),
        AggregatedMetrics::F64(MetricData::ExponentialHistogram(data)),
    );
    let mut families = BTreeMap::new();
    add_metric(&mut families, &metric, &[]);
    assert!(families.is_empty());
}

#[test]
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
fn test_start_closes_connections_in_error() {
    if run_alone("test_start_closes_connections_in_error") {
        return;
    }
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
fn test_accept_loop_stops_when_an_accept_fails_for_good() {
    crate::rpc::connection::tests::logging(|| {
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
/// retried until a file is free, as Go's `http.Server.Serve` does, and a
/// server closes while its accepts fail: in a process of its own, whose files
/// the test runs out of, with the sockets of its clients open before. io_uring
/// takes the limit of files of an accept when the accept starts: the servers
/// start under the lowered limit.
#[cfg(target_os = "linux")]
#[test]
fn test_start_and_accept_when_the_files_run_out() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    use socket2::{Domain, Socket, Type};

    if run_alone("test_start_and_accept_when_the_files_run_out") {
        return;
    }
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
    metrics.close();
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
    fn wait_for_failure(&self, peer: SocketAddr) {
        let failure = format!("Failed to serve a connection of the metrics peer={peer} ");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let logs = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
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
