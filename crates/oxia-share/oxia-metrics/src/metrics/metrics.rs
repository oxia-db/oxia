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

use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use compio_tls::rustls::ServerConfig;
use grpc_compio::server::{HttpBody, HttpServer, Listener, Slot, SlotContext, SlotHandle};
use grpc_compio::transport::{self, ServerTlsConfig};
use http::header::CONTENT_TYPE;
use http::{HeaderValue, Request, Response, StatusCode};
use opentelemetry::Key;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{Instrument, SdkMeterProvider, Stream};
use prometheus::{Registry, TextEncoder};
use socket2::{Domain, Protocol, Socket, TcpKeepalive, Type};

use super::super::collector::HistogramCollector;
use super::process::ProcessCollector;
use crate::error::StartError;

/// The target of the logs here: that of the module before it moved into a
/// file of its own, so that the filters on it still apply.
const LOG_TARGET: &str = "oxia_metrics::metrics";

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
/// [`gather`] on `/metrics`, over HTTP/1.1, on a slot of its own.
///
/// Dropped, it closes, which nothing waits for.
#[derive(Debug)]
pub struct PrometheusMetrics {
    port: u16,
    slot: SlotHandle,
}

impl PrometheusMetrics {
    /// Starts serving the metrics on `address`, as Go's `Start`, with `tls` if
    /// it is given, and returns once they are served. The system picks the port
    /// for port 0. It must be called on a runtime of compio's.
    ///
    /// # Errors
    ///
    /// If the address can't be bound, or if the slot can't start.
    pub async fn start(
        address: SocketAddr,
        tls: Option<Arc<ServerConfig>>,
    ) -> Result<PrometheusMetrics, StartError> {
        let started = start_slot(address, tls).await;
        let (port, slot) = started.map_err(|source| StartError { address, source })?;
        Ok(PrometheusMetrics { port, slot })
    }

    /// The port that the metrics are served on, as Go's `Port`.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Stops serving, as Go's `Close`: the port is free once it returns.
    pub async fn close(self) {
        self.slot.shutdown();
        // A slot that failed has logged why
        let _ = self.slot.await;
    }
}

/// Binds `address` and serves the metrics on it, on a slot of their own, which
/// serves once this returns its port and its handle.
async fn start_slot(
    address: SocketAddr,
    tls: Option<Arc<ServerConfig>>,
) -> io::Result<(u16, SlotHandle)> {
    // Not by the slot, which would share the port with another server that
    // does, rather than fail
    let socket = listen(address)?;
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

/// A socket that listens on `address` with the options of Go's: IPv6's wildcard
/// address takes IPv4's clients too, whatever the system's default, the backlog
/// is the system's largest, and the connections, which take it from the socket,
/// have TCP keep-alive.
fn listen(address: SocketAddr) -> io::Result<TcpListener> {
    let socket = Socket::new(
        Domain::for_address(address),
        Type::STREAM,
        Some(Protocol::TCP),
    )?;
    if address.is_ipv6() && address.ip().is_unspecified() {
        socket.set_only_v6(false)?;
    }
    socket.set_reuse_address(true)?;
    let keepalive = TcpKeepalive::new()
        .with_time(TCP_KEEPALIVE_TIME)
        .with_interval(TCP_KEEPALIVE_TIME)
        .with_retries(TCP_KEEPALIVE_RETRIES);
    socket.set_tcp_keepalive(&keepalive)?;
    socket.bind(&address.into())?;
    socket.listen(i32::MAX)?;
    Ok(socket.into())
}

/// The server of the metrics on `socket`.
fn new_server(
    socket: TcpListener,
    tls: Option<Arc<ServerConfig>>,
) -> Result<HttpServer, transport::Error> {
    let server = HttpServer::builder()
        .listener(Listener::from_std(socket)?)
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
