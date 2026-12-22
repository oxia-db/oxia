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
use std::future::poll_fn;
use std::io;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::{Arc, LazyLock, mpsc};
use std::task::Poll;
use std::thread::{self, JoinHandle};

use compio::net::TcpListener;
use compio_tls::TlsAcceptor;
use compio_tls::rustls::ServerConfig;
use http::StatusCode;
use opentelemetry::Key;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{Instrument, SdkMeterProvider, Stream};
use oxia_rt::Runtime;
use prometheus::{Registry, TextEncoder};
use tokio::sync::oneshot;

use super::super::collector::HistogramCollector;
use super::process::ProcessCollector;
use oxia_backoff::backoff::new_accept_back_off;
use oxia_http::http1::{self, Response};
use oxia_http::is_temporary;
use oxia_http::tcp::{self, TcpIo, TlsIo};

/// The target of the logs here: that of the module before it moved into a
/// file of its own, so that the filters on it still apply.
const LOG_TARGET: &str = "oxia_metrics::metrics";

/// Why the metrics don't start when their thread ends before it reports its
/// start, which it does only if it panics.
const THREAD_STOPPED: &str = "the metrics thread stopped";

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
/// [`gather`] on `/metrics`, over HTTP/1.1, on a thread of its own, until it is
/// closed or dropped.
#[derive(Debug)]
pub struct PrometheusMetrics {
    port: u16,
    stop: Option<oneshot::Sender<Infallible>>,
    thread: Option<JoinHandle<()>>,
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

impl PrometheusMetrics {
    /// Starts serving the metrics on `bind_address`, `host:port`, as Go's
    /// `Start`, with `tls` if it is given.
    ///
    /// # Errors
    ///
    /// If the address can't be bound, or if the thread can't start compio.
    pub fn start(
        bind_address: &str,
        tls: Option<Arc<ServerConfig>>,
    ) -> Result<PrometheusMetrics, StartError> {
        let start_error = |source| StartError {
            bind_address: bind_address.to_owned(),
            source,
        };
        let (bound, started) = mpsc::channel();
        let (stop, stopped) = oneshot::channel();
        let address = bind_address.to_owned();
        let thread = thread::Builder::new()
            .name("oxia-metrics".to_owned())
            .spawn(move || {
                let served = Runtime::block_on_compio(|runtime| {
                    serve(runtime, address, tls, bound.clone(), stopped)
                });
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
                Err(start_error(error))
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

/// Binds `address`, reports its port or why it couldn't, and serves until
/// `stopped` ends.
async fn serve(
    runtime: Runtime,
    address: String,
    tls: Option<Arc<ServerConfig>>,
    bound: mpsc::Sender<io::Result<u16>>,
    stopped: oneshot::Receiver<Infallible>,
) {
    let socket = match oxia_http::bind("metrics", &address, std::num::NonZeroUsize::MIN).await {
        Ok(mut sockets) => sockets.pop().expect("checked: a socket for each server"),
        Err(error) => {
            let _ = bound.send(Err(error.source));
            return;
        }
    };
    let local = socket.local_addr().expect("a bound socket has an address");
    let listener = TcpListener::from_std(socket).expect("compio takes any socket of Unix");
    let scheme = if tls.is_some() { "https" } else { "http" };
    tracing::info!(
        target: LOG_TARGET,
        "Serving Prometheus metrics at {scheme}://localhost:{}/metrics",
        local.port()
    );
    let _ = bound.send(Ok(local.port()));
    let acceptor = tls.map(|tls| {
        let mut config = (*tls).clone();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        TlsAcceptor::from(Arc::new(config))
    });
    accept_loop(&runtime, &listener, acceptor, stopped).await;
    // compio closes a socket that is dropped on its runtime later, which ends
    // with this thread: the port is free once it returns
    let _ = listener.close().await;
}

/// Serves the connections of `listener` until `stopped` ends, or an accept
/// fails for good. An accept that fails for a while, as when the files run
/// out, is retried after a delay, as Go's `http.Server.Serve` does.
async fn accept_loop(
    runtime: &Runtime,
    listener: &TcpListener,
    acceptor: Option<TlsAcceptor>,
    stopped: oneshot::Receiver<Infallible>,
) {
    let mut stopped = pin!(stopped);
    let mut backoff = new_accept_back_off();
    loop {
        let error = match until_stopped(stopped.as_mut(), listener.accept()).await {
            None => return,
            Some(Ok((stream, peer))) => {
                backoff = new_accept_back_off();
                tcp::set_options(&stream);
                runtime
                    .spawn(serve_connection(stream, peer, acceptor.clone()))
                    .detach();
                continue;
            }
            Some(Err(error)) => error,
        };
        if !is_temporary(&error) {
            tracing::error!(target: LOG_TARGET, %error, "Failed to serve metrics");
            return;
        }
        let delay = backoff.next().expect("the backoff of accepts never ends");
        tracing::warn!(target: LOG_TARGET, %error, ?delay, "Accept failed, retrying");
        if until_stopped(stopped.as_mut(), runtime.sleep(delay))
            .await
            .is_none()
        {
            return;
        }
    }
}

/// The output of `future`, unless `stopped` ends first.
async fn until_stopped<T>(
    mut stopped: Pin<&mut oneshot::Receiver<Infallible>>,
    future: impl Future<Output = T>,
) -> Option<T> {
    let mut future = pin!(future);
    poll_fn(|cx| {
        if stopped.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        future.as_mut().poll(cx).map(Some)
    })
    .await
}

async fn serve_connection(
    stream: compio::net::TcpStream,
    peer: SocketAddr,
    tls: Option<TlsAcceptor>,
) {
    let served = match tls {
        None => http1::serve_connection(TcpIo::new(stream), handle)
            .await
            .map_err(|error| error.to_string()),
        Some(acceptor) => match acceptor.accept(stream).await {
            Ok(stream) => http1::serve_connection(TlsIo::new(stream), handle)
                .await
                .map_err(|error| error.to_string()),
            Err(error) => Err(error.to_string()),
        },
    };
    if let Err(error) = served {
        tracing::debug!(
            target: LOG_TARGET,
            %peer, %error, "Failed to serve a connection of the metrics"
        );
    }
}

/// The metrics on `/metrics`, as promhttp's handler gives them, and Go's
/// `404 page not found` on any other path.
fn handle(path: &str) -> Response {
    if path == "/metrics" {
        return Response {
            status: StatusCode::OK,
            content_type: TEXT_CONTENT_TYPE,
            body: gather().into_bytes(),
        };
    }
    Response {
        status: StatusCode::NOT_FOUND,
        content_type: "text/plain; charset=utf-8",
        body: b"404 page not found\n".to_vec(),
    }
}

#[cfg(test)]
#[path = "../test/metrics/metrics.rs"]
mod tests;
