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

//! The coordinator ([its design](../../../../docs/rust/6-coordinator.md)): what it starts from, how it
//! starts, and how it closes.

use std::fmt;
use std::sync::Arc;

use grpc_compio::server::SlotHandle;
use oxia_async::CancellationToken;
use oxia_lifecycle::Lifecycle;
use oxia_coord_metadata::MetadataProvider;
use oxia_coord_metadata::error::MetadataError;
use oxia_metrics::PrometheusMetrics;
use oxia_net::resolve_bind_address;
use oxia_rpc::error::GrpcServerError;
use oxia_rpc::server::GrpcServer;
use oxia_tls::ClientTlsConfig;

use crate::config::{CoordinatorConfig, MetadataConfig};
use crate::configured_provider::ConfiguredProvider;
use crate::error::CoordinatorError;
use crate::rpc::{CoordinationProvider, GrpcCoordinationProvider};
use crate::slot::{CoordinatorSlot, NewMetadataProvider};

#[cfg(test)]
#[path = "test/coordinator/mod.rs"]
mod tests;

type NewCoordinationProvider<C> = dyn Fn(Option<ClientTlsConfig>, String) -> C + Send + Sync;

/// A coordinator, as Go's `Coordinator`: one of those that share the metadata of a cluster, of which one at
/// a time leads, and manages the cluster. The others stand by, and send the admins to it.
///
/// It is made in a context, from its configuration, where it keeps the metadata, and how it calls the data
/// servers. Nothing runs until its [`bootstrap`](Lifecycle::bootstrap), and nothing once its
/// [`close`](Lifecycle::close) returns. Dropped once it has started, it ends all that it runs too, which
/// nothing waits for.
///
/// Neither a leadership that is lost nor a document that can't be read ends it, unlike Go's, which ends its
/// process: it stands by, and leads again once it can.
#[must_use = "a coordinator runs nothing until its bootstrap, and closes once dropped"]
pub struct Coordinator<P = ConfiguredProvider, C = GrpcCoordinationProvider>
where
    P: MetadataProvider,
    C: CoordinationProvider,
{
    /// The parent of the contexts of what the coordinator runs, and a child of the host's, which ends it.
    /// The close cancels it too, and nothing that the coordinator runs does.
    ctx: CancellationToken,
    config: CoordinatorConfig,
    new_metadata_provider: Arc<NewMetadataProvider<P>>,
    /// It is given the TLS of the connections, which the start loads.
    new_coordination_provider: Arc<NewCoordinationProvider<C>>,
    /// None until it starts. Dropped, it closes by itself.
    slot: Option<SlotHandle<CoordinatorSlot<P, C>>>,
    /// None until the slot is ready, and if they are disabled.
    metrics: Option<PrometheusMetrics>,
}

impl Coordinator {
    /// A coordinator that keeps the metadata where its configuration says, as Go's `New`, and calls the data
    /// servers over gRPC.
    ///
    /// The `config` is a [`Config`](crate::config::Config), which never changes, or a [`CoordinatorConfig`] of
    /// a file: the coordinator watches it as it runs, and applies what it can of each version, the level of
    /// the logs.
    ///
    /// The host cancels `ctx` to have the coordinator close, or stop its start. The coordinator makes a child
    /// of it, and never cancels it: a host can give the same one to all that it runs.
    pub fn new(ctx: CancellationToken, config: impl Into<CoordinatorConfig>) -> Self {
        Coordinator::with_providers(
            ctx,
            config,
            ConfiguredProvider::try_new,
            GrpcCoordinationProvider::new,
        )
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> Coordinator<P, C> {
    /// As [`new`](Coordinator::new), with the metadata on the provider that `new_metadata_provider` makes, and
    /// with the calls of the one that `new_coordination_provider` does, such as those of a test.
    ///
    /// Both are made on the thread of the coordinator, each in a context or for a TLS that the coordinator
    /// gives it. The first one is made once, as the coordinator starts, and the second one each time that it
    /// leads, for the calls to the data servers of the instance of the id that it is given.
    pub fn with_providers(
        ctx: CancellationToken,
        config: impl Into<CoordinatorConfig>,
        new_metadata_provider: impl Fn(CancellationToken, &MetadataConfig) -> Result<P, MetadataError>
        + Send
        + Sync
        + 'static,
        new_coordination_provider: impl Fn(Option<ClientTlsConfig>, String) -> C + Send + Sync + 'static,
    ) -> Self {
        Coordinator {
            ctx: ctx.child_token(),
            config: config.into(),
            new_metadata_provider: Arc::new(new_metadata_provider),
            new_coordination_provider: Arc::new(new_coordination_provider),
            slot: None,
            metrics: None,
        }
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> Lifecycle for Coordinator<P, C> {
    type Error = CoordinatorError;

    /// Starts the coordinator, then waits for the end of its context: whoever runs the coordinator only has
    /// this to wait for, and [closes](Self::close) it then. It must be called on a runtime of compio's, which
    /// the coordinator needs until it has closed.
    ///
    /// The ports serve whether the coordinator leads or not. The metrics are served last, once they do.
    ///
    /// # Errors
    ///
    /// The start failed: the configuration is refused; the TLS or the authentication of a port can't be
    /// configured, nor the TLS of the connections to the data servers; a port can't be bound, that of the
    /// metrics too; or the place of the metadata isn't there, such as Kubernetes outside of a pod.
    ///
    /// What the coordinator started has then ended, and its ports are free. Another start takes a new
    /// coordinator.
    ///
    /// # Panics
    ///
    /// If the slot of a coordinator that has started ends before anyone closes it: it never does by itself,
    /// so it panicked, or a port broke, such as one that can accept no more.
    ///
    /// It is a bug. The slot gives up the leadership if it still can, in 5 s at most, or else another coordinator
    /// leads once it expires. A binary should end on it, wherever it comes, as `oxia-rs` does with
    /// `oxia_panic::exit_on_panic`. The panic of a task that isn't the slot's own goes unnoticed without such a
    /// hook, and the slot goes on.
    async fn bootstrap(&mut self) -> Result<(), CoordinatorError> {
        let ctx = &self.ctx;
        if let Some(slot) = &mut self.slot {
            wait_for_cancel(ctx, slot).await;
            return Ok(());
        }
        if ctx.is_cancelled() {
            return Ok(());
        }
        let config = self.config.config().clone().complete()?;
        // The look-up of the host of an address may take long
        let opening = async {
            // Go configures and binds the internal port first
            let internal = GrpcServer::new("internal gRPC", &config.server.internal).await?;
            let metrics = &config.observability.metric;
            let metrics = if metrics.is_enabled() {
                let tls = metrics.tls.try_into_server_tls_conf()?;
                let address = resolve_bind_address(&metrics.bind_address).await;
                let address = address.map_err(|source| GrpcServerError::BindFailed {
                    name: "metrics".to_owned(),
                    bind_address: metrics.bind_address.clone(),
                    source,
                })?;
                Some((address, tls))
            } else {
                None
            };
            let tls = config.controller.tls.try_into_client_tls_conf()?;
            let public = GrpcServer::new("public gRPC", &config.server.public).await?;
            Ok::<_, CoordinatorError>((internal, metrics, tls, public))
        };
        let Some(opened) = ctx.run_until_cancelled(opening).await else {
            return Ok(());
        };
        let (internal, metrics, tls, public) = opened?;

        let new_coordination_provider = Arc::clone(&self.new_coordination_provider);
        let slot = CoordinatorSlot::bootstrap(
            ctx.clone(),
            config,
            self.config.file().cloned(),
            Arc::clone(&self.new_metadata_provider),
            move |instance_id| new_coordination_provider(tls.clone(), instance_id),
            public,
            internal,
        );
        let slot = self.slot.insert(slot);
        let mut started = tokio::select! {
            biased;
            () = ctx.cancelled() => return Ok(()),
            ready = slot.ready() => ready.map_err(CoordinatorError::from),
        };
        if started.is_ok()
            && let Some((address, tls)) = metrics
        {
            // Not cut by the context: dropped halfway, its slot would keep the port for a while
            match PrometheusMetrics::start(address, tls).await {
                Ok(metrics) => self.metrics = Some(metrics),
                Err(error) => started = Err(error.into()),
            }
        }
        if let Err(error) = started {
            // Why the slot failed counts first
            self.close().await?;
            return Err(error);
        }
        // As Go: some tests wait for this line of a server in a container
        for (name, address) in ["public", "internal"].iter().zip(slot.local_addrs()) {
            tracing::info!(grpc_server = name, bind_address = %address, "Started Grpc server");
        }
        // A slot that failed since it was ready has ended too, whenever it did
        wait_for_cancel(ctx, slot).await;
        Ok(())
    }

    /// Closes the coordinator, as Go's `Close`: cancels its context, not the host's, then waits until all that
    /// it runs has ended. Nothing of it runs once this returns, even if the slot failed as it closed, which it
    /// says.
    ///
    /// The health says that the coordinator closes, then each port gives the calls left 5 s to end, and cuts
    /// those that still wait for their client. The cluster closes meanwhile, and the coordinator gives up its
    /// leadership, once the store that is under way has ended. The metrics stop last, as they tell of the
    /// close too.
    async fn close(&mut self) -> Result<(), CoordinatorError> {
        self.ctx.cancel();
        // The slot of grpc-compio knows no context: it is told
        let closed = match self.slot.take() {
            Some(slot) => {
                slot.shutdown();
                slot.await.map_err(CoordinatorError::from)
            }
            None => Ok(()),
        };
        if let Err(error) = &closed {
            tracing::error!(%error, "The coordinator stopped");
        }
        // Last, as they tell of the close too
        if let Some(metrics) = self.metrics.take() {
            metrics.close().await;
        }
        closed
    }
}

/// Waits until `ctx`, the context of a coordinator that has started, is cancelled.
///
/// # Panics
///
/// If its slot ends first: nobody closed it, so it failed.
async fn wait_for_cancel<M>(ctx: &CancellationToken, slot: &mut SlotHandle<M>) {
    tokio::select! {
        biased;
        () = ctx.cancelled() => {}
        ended = slot => panic!("the slot of the coordinator failed: {ended:?}"),
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> fmt::Debug for Coordinator<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Coordinator")
            .field("config", self.config.config())
            .finish_non_exhaustive()
    }
}
