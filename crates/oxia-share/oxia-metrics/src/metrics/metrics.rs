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
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use compio_tls::rustls::ServerConfig;
use grpc_compio::server::{HttpBody, HttpServer, Slot, SlotContext, SlotHandle};
use grpc_compio::transport::ServerTlsConfig;
use http::header::CONTENT_TYPE;
use http::{HeaderValue, Request, Response, StatusCode};
use opentelemetry::Key;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{Instrument, SdkMeterProvider, Stream};
use prometheus::{Registry, TextEncoder};

use super::super::collector::HistogramCollector;
use super::process::ProcessCollector;

/// The target of the logs here: that of the module before it moved into a
/// file of its own, so that the filters on it still apply.
const LOG_TARGET: &str = "oxia_metrics::metrics";

/// The content type of the text format of Prometheus, as promhttp gives it.
const TEXT_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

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
        .with_resource(build_resource())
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
fn build_resource() -> Resource {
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

/// Why the server of the metrics couldn't start: its address couldn't be
/// bound.
#[derive(Debug, thiserror::Error)]
#[error("failed to start the metrics server on {bind_address}: {source}")]
pub struct StartError {
    /// The address that it was to bind.
    pub bind_address: String,
    /// Why: the address isn't one, or the system refused it.
    pub source: io::Error,
}

/// Serves the metrics on `bind_address`, `host:port`, as Go's
/// `PrometheusMetrics`: [`gather`] on `/metrics`, over HTTP/1.1, with `tls` if
/// it is given. They have a slot of their own, so that a scrape holds no
/// other up, and it serves once this returns.
///
/// # Errors
///
/// If the address can't be bound, or if the slot can't start.
pub async fn serve(
    bind_address: &str,
    tls: Option<Arc<ServerConfig>>,
) -> Result<SlotHandle, StartError> {
    let start_error = |source| StartError {
        bind_address: bind_address.to_owned(),
        source,
    };
    let address = oxia_http::resolve("metrics", bind_address).await;
    let address = address.map_err(|error| start_error(error.source))?;
    let scheme = if tls.is_some() { "https" } else { "http" };
    let slot = Slot::new("metrics")
        .add_server(move |_: SlotContext| {
            let server = HttpServer::builder()
                .listen(address)
                // A connection that a client keeps alive doesn't hold the close
                .shutdown_grace(Duration::ZERO)
                .add_service("/", async |request: Request<HttpBody>| {
                    answer_request(request.uri().path())
                });
            match tls {
                Some(tls) => server.tls_config(ServerTlsConfig::from_rustls(tls)),
                None => Ok(server),
            }
        })
        .serve();
    if let Err(error) = slot.ready().await {
        // Its files are free once it has ended
        let _ = slot.await;
        return Err(start_error(io::Error::other(error)));
    }
    tracing::info!(
        target: LOG_TARGET,
        "Serving Prometheus metrics at {scheme}://localhost:{}/metrics",
        slot.local_addrs()[0].port()
    );
    Ok(slot)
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
