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

use std::convert::Infallible;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, LazyLock, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use compio_tls::rustls::ServerConfig;
use grpc_compio::server::{HttpBody, HttpServer, Listener, Slot, SlotContext, SlotHandle};
use grpc_compio::transport::{self, ServerTlsConfig};
use http::header::CONTENT_TYPE;
use http::{HeaderValue, Request, Response, StatusCode};
use opentelemetry::Key;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{Instrument, SdkMeterProvider, Stream};
use oxia_rt::Runtime;
use prometheus::{Registry, TextEncoder};
use tokio::sync::oneshot;

use super::super::collector::HistogramCollector;
use super::process::ProcessCollector;

/// The target of the logs here: that of the module before it moved into a
/// file of its own, so that the filters on it still apply.
const LOG_TARGET: &str = "oxia_metrics::metrics";

/// Why the metrics don't start when their thread ends before it reports its
/// start, which it does only if it panics.
const THREAD_STOPPED: &str = "the metrics thread stopped";

/// The content type of the text format of Prometheus, as promhttp gives it.
const TEXT_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The largest head of a request that the server reads.
const MAX_HEAD_SIZE: u32 = 64 * 1024;

/// How long a connection is idle before Go's sockets probe it, and the time
/// between the probes. oxia-rpc, which has them for gRPC, builds on this crate.
const TCP_KEEPALIVE_TIME: Duration = Duration::from_secs(15);

/// The probes that go unanswered before Go's sockets fail the connection.
const TCP_KEEPALIVE_RETRIES: u32 = 9;

const CARDINALITY_LIMIT: usize = 1 << 16;

/// The provider that Oxia's metrics, and roble's, are recorded through, as Go's
/// global meter provider: one per process.
#[must_use]
pub fn meter_provider() -> &'static SdkMeterProvider {
    &PIPELINE.provider
}

/// The metrics of the process, in the text format of Prometheus, as Go's
/// promhttp handler serves them on `/metrics`: those of the SDK, as the
/// official exporter gives them, nanometer's histograms, named and labelled
/// the same way, and the metrics of the process, as client_golang's process
/// collector gives them. Every family has a `# HELP` line, empty for a family
/// without a description, as client_golang writes it.
#[must_use]
pub fn gather() -> String {
    let mut families = PIPELINE.registry.gather();
    families.extend(PIPELINE.histograms.gather());
    families.sort_by(|a, b| a.name().cmp(b.name()));
    let encoder = TextEncoder::new();
    let mut text = String::new();
    for family in &families {
        if family.help().is_empty() {
            text.push_str("# HELP ");
            text.push_str(family.name());
            text.push_str(" \n");
        }
        encoder
            .encode_utf8(std::slice::from_ref(family), &mut text)
            .expect("checked: a registry gives no family without a metric, nor without a name");
    }
    text
}

struct Collection {
    provider: SdkMeterProvider,
    /// The exporter's, and the process's.
    registry: Registry,
    /// nanometer's histograms', apart: a registry takes one collector without
    /// descriptions, as the exporter's is.
    histograms: Registry,
}

static PIPELINE: LazyLock<Collection> = LazyLock::new(|| {
    let registry = Registry::new();
    let exporter = opentelemetry_prometheus::exporter()
        .with_registry(registry.clone())
        .build()
        .expect("checked: a new registry has no collector to clash with");
    let histograms = Registry::new();
    histograms
        .register(Box::new(HistogramCollector::default()))
        .expect("checked: a new registry has no collector to clash with");
    registry
        .register(Box::new(ProcessCollector::default()))
        .expect("checked: the exporter's collector has no description to clash with");
    let provider = SdkMeterProvider::builder()
        .with_reader(exporter)
        .with_resource(resource())
        .with_view(|_: &Instrument| {
            Stream::builder()
                .with_cardinality_limit(CARDINALITY_LIMIT)
                .build()
                .ok()
        })
        .build();
    Collection {
        provider,
        registry,
        histograms,
    }
});

/// The resource of the process, which `target_info` gives: as Go's, it names
/// an unknown service after its executable, unless `OTEL_SERVICE_NAME` names it.
fn resource() -> Resource {
    let resource = Resource::builder().build();
    let unknown = resource
        .get(&Key::from_static_str("service.name"))
        .is_none_or(|name| name.as_str() == "unknown_service");
    let executable = std::env::current_exe().ok();
    let executable = executable.as_ref().and_then(|path| path.file_name());
    match executable {
        Some(executable) if unknown => {
            let name = format!("unknown_service:{}", executable.to_string_lossy());
            Resource::builder().with_service_name(name).build()
        }
        _ => resource,
    }
}

/// The server of the metrics, as Go's `PrometheusMetrics`: it serves
/// [`gather`] on `/metrics`, over HTTP/1.1, on a slot of its own, until it is
/// closed or dropped.
#[derive(Debug)]
pub struct PrometheusMetrics {
    port: u16,
    stop: Option<oneshot::Sender<Infallible>>,
    /// Holds the handle of the slot, which another thread can't take, and
    /// waits for its end on compio.
    thread: Option<JoinHandle<()>>,
}

/// Why the server of the metrics couldn't start: its address couldn't be
/// bound.
#[derive(Debug, thiserror::Error)]
#[error("failed to start the metrics server on {address}: {source}")]
pub struct StartError {
    /// The address that it was to bind.
    pub address: SocketAddr,
    /// Why the system refused it.
    pub source: io::Error,
}

impl PrometheusMetrics {
    /// Starts serving the metrics on `address`, as Go's `Start`, with `tls` if
    /// it is given. The system picks the port for port 0.
    ///
    /// # Errors
    ///
    /// If the address can't be bound, or if the thread can't start compio.
    pub fn start(
        address: SocketAddr,
        tls: Option<Arc<ServerConfig>>,
    ) -> Result<PrometheusMetrics, StartError> {
        let (bound, started) = mpsc::channel();
        let (stop, stopped) = oneshot::channel();
        let thread = thread::Builder::new()
            .name("oxia-metrics".to_owned())
            .spawn(move || {
                let served =
                    Runtime::block_on_compio(|_| serve(address, tls, bound.clone(), stopped));
                if let Err(error) = served {
                    // The receiver waits for the start
                    let _ = bound.send(Err(error));
                }
            })
            .expect("failed to spawn thread");
        let started = started.recv();
        let started = started.unwrap_or(Err(io::Error::other(THREAD_STOPPED)));
        match started {
            Ok(port) => Ok(PrometheusMetrics {
                port,
                stop: Some(stop),
                thread: Some(thread),
            }),
            Err(error) => {
                let _ = thread.join();
                Err(StartError {
                    address,
                    source: error,
                })
            }
        }
    }

    /// The port that the metrics are served on, as Go's `Port`.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Stops serving, as Go's `Close`: the port is free once it returns.
    pub fn close(mut self) {
        self.stop_serving();
    }

    fn stop_serving(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for PrometheusMetrics {
    fn drop(&mut self) {
        self.stop_serving();
    }
}

/// Starts serving on `address`, reports its port or why it couldn't, and stops
/// once `stopped` ends.
async fn serve(
    address: SocketAddr,
    tls: Option<Arc<ServerConfig>>,
    bound: mpsc::Sender<io::Result<u16>>,
    stopped: oneshot::Receiver<Infallible>,
) {
    let (port, slot) = match start_slot(address, tls).await {
        Ok(started) => started,
        Err(error) => {
            let _ = bound.send(Err(error));
            return;
        }
    };
    let _ = bound.send(Ok(port));
    let _ = stopped.await;
    slot.shutdown();
    // A slot that failed has logged why
    let _ = slot.await;
}

/// Binds `address` and serves the metrics on it, on a slot of their own, which
/// serves once this returns its port and its handle.
async fn start_slot(
    address: SocketAddr,
    tls: Option<Arc<ServerConfig>>,
) -> io::Result<(u16, SlotHandle)> {
    // Not by the slot, which would share the port with another server that
    // does, rather than fail
    let socket = TcpListener::bind(address)?;
    let port = socket.local_addr()?.port();
    let scheme = if tls.is_some() { "https" } else { "http" };
    let slot = Slot::new("metrics")
        .add_server(move |_: SlotContext| new_server(socket, tls))
        .serve();
    if let Err(error) = slot.ready().await {
        // Its files are free once it has ended
        let _ = slot.await;
        return Err(io::Error::other(error));
    }
    tracing::info!(
        target: LOG_TARGET,
        "Serving Prometheus metrics at {scheme}://localhost:{port}/metrics"
    );
    Ok((port, slot))
}

/// The server of the metrics on `socket`, whose connections have the options
/// of Go's.
fn new_server(
    socket: TcpListener,
    tls: Option<Arc<ServerConfig>>,
) -> Result<HttpServer, transport::Error> {
    let server = HttpServer::builder()
        .listener(Listener::from_std(socket)?)
        .tcp_keepalive(TCP_KEEPALIVE_TIME)
        .tcp_keepalive_interval(TCP_KEEPALIVE_TIME)
        .tcp_keepalive_retries(TCP_KEEPALIVE_RETRIES)
        .max_header_size(MAX_HEAD_SIZE)
        // A scrape that a client is slow to read doesn't hold the close
        .shutdown_grace(Duration::ZERO)
        .add_service("/", async |request: Request<HttpBody>| {
            answer_request(request.uri().path())
        });
    match tls {
        Some(tls) => server.tls_config(ServerTlsConfig::from_rustls(tls)),
        None => Ok(server),
    }
}

/// The metrics on `/metrics`, as promhttp's handler gives them, and Go's
/// `404 page not found` on any other path.
fn answer_request(path: &str) -> Response<HttpBody> {
    let (status, content_type, body) = if path == "/metrics" {
        (StatusCode::OK, TEXT_CONTENT_TYPE, gather())
    } else {
        let body = "404 page not found\n".to_owned();
        (StatusCode::NOT_FOUND, "text/plain; charset=utf-8", body)
    };
    let mut response = Response::new(HttpBody::from(body));
    *response.status_mut() = status;
    let content_type = HeaderValue::from_static(content_type);
    response.headers_mut().insert(CONTENT_TYPE, content_type);
    response
}

#[cfg(test)]
#[path = "../test/metrics/metrics.rs"]
mod tests;
