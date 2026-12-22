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

use std::cell::OnceCell;
use std::convert::Infallible;
use std::future::poll_fn;
use std::marker::PhantomData;
use std::net::TcpListener;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::{io, iter, mem, thread};

use oxia_auth::{AuthenticationProvider, SendProvider};
use oxia_rpc::grpc_server::{BridgeEnd, GrpcServer};
use oxia_rt::Runtime;
use oxia_tls::rustls::ServerConfig;
use tokio::sync::oneshot;

use crate::router::inbox::{Inbox, Sender, ToCore};
use crate::router::service::{CoreState, InternalRouter, PublicRouter, serve_inbox};
use crate::router::shards::{Place, Shard, Shards};
use crate::router::stream::{CoreId, Streams};
use crate::router::table::ToControl;
use oxia_dscp::assignment::ShardAssignmentsDispatcher;

use super::control::{Event, Step};
use super::core_parts::{CloseShared, Factory, Lead, NewShards};
use super::error::StartError;
use super::standalone_shards::StandaloneShards;
use super::threads::spawn;

/// What a core starts with.
pub(super) struct Core<S, N, P> {
    pub(super) id: CoreId,
    pub(super) inbox: Inbox<ToCore>,
    /// To the inbox of each core, in their order.
    pub(super) inboxes: Vec<Sender<ToCore>>,
    /// To the table of the shards, on the control thread.
    pub(super) table: Sender<ToControl>,
    /// The end of the bridge that the internal port's calls of the
    /// coordinator for no shard cross to the control thread, but in a
    /// standalone server.
    pub(super) bridge: Option<BridgeEnd>,
    /// The id of the instance that the `MANIFEST` has, if it has one.
    pub(super) instance_id: Option<String>,
    pub(super) authority_validation: bool,
    /// The shards that the core leads before it serves, in a standalone
    /// server.
    pub(super) standalone: Option<StandaloneShards>,
    pub(super) new_shards: N,
    pub(super) ports: P,
    pub(super) steps: Inbox<Step>,
    pub(super) events: Sender<Event>,
    pub(super) shard: PhantomData<fn() -> S>,
}

pub(super) trait Ports: 'static {
    fn serve<S: Shard>(
        self,
        runtime: &Runtime,
        state: &Rc<CoreState<S>>,
        bridge: Option<BridgeEnd>,
        authority_validation: bool,
    ) -> Vec<GrpcServer>;
}

pub(super) struct TcpPorts {
    pub(super) public: TcpListener,
    pub(super) public_tls: Option<Arc<ServerConfig>>,
    pub(super) public_auth: Option<SendProvider>,
    /// None in a standalone server.
    pub(super) internal: Option<TcpListener>,
    pub(super) internal_tls: Option<Arc<ServerConfig>>,
    pub(super) internal_auth: Option<SendProvider>,
}

impl Ports for TcpPorts {
    fn serve<S: Shard>(
        self,
        runtime: &Runtime,
        state: &Rc<CoreState<S>>,
        bridge: Option<BridgeEnd>,
        authority_validation: bool,
    ) -> Vec<GrpcServer> {
        // Go starts the internal server first, and closes the public one
        // first
        let internal = self.internal.map(|socket| {
            let router = Rc::new(InternalRouter::new(Rc::clone(state)));
            let auth = self.internal_auth.map(shared);
            let tls = self.internal_tls;
            GrpcServer::serve_bridged(runtime, "internal", socket, router, tls, auth, bridge)
        });
        let router = Rc::new(PublicRouter::new(Rc::clone(state), authority_validation));
        let auth = self.public_auth.map(shared);
        let public = GrpcServer::serve(
            runtime,
            "public",
            self.public,
            router,
            self.public_tls,
            auth,
        );
        iter::once(public).chain(internal).collect()
    }
}

/// Starts the thread of `core`, which runs until `stopped` ends.
pub(super) fn spawn_core<S: Shard>(
    core: Core<S, Factory<S>, TcpPorts>,
    stopped: oneshot::Receiver<Infallible>,
) -> thread::JoinHandle<io::Result<()>> {
    let ended = Ended(core.events.clone());
    spawn(format!("oxia-core-{}", core.id.0), move || {
        // Dropped once the thread has dropped the rest, or as it unwinds
        let _ended = ended;
        Runtime::block_on_compio(|runtime| run_core(runtime, core, stopped))
    })
}

/// Tells the control thread, once dropped, that the thread of its core has
/// ended.
pub(super) struct Ended(pub(super) Sender<Event>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.send(Event::Ended);
    }
}

/// Runs `core` until the control thread sends it no more steps, or until
/// `stopped` ends, which stops it in the middle of a step too.
pub(super) async fn run_core<S: Shard, N: NewShards<S>, P: Ports>(
    runtime: Runtime,
    core: Core<S, N, P>,
    mut stopped: oneshot::Receiver<Infallible>,
) {
    let mut serving = pin!(serve_core(runtime, core));
    poll_fn(|cx| {
        if serving.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        Pin::new(&mut stopped).poll(cx).map(|_| ())
    })
    .await;
}

/// Serves the ports and the inbox of `core`, and takes each step of the close
/// that the control thread sends, until it sends no more. In a standalone
/// server, the core first leads the shards that the table placed on it, and
/// serves no port if it fails to.
async fn serve_core<S: Shard, N: NewShards<S>, P: Ports>(runtime: Runtime, core: Core<S, N, P>) {
    let Core {
        id,
        inbox,
        inboxes,
        table,
        bridge,
        instance_id,
        authority_validation,
        standalone,
        new_shards,
        ports,
        steps,
        events,
        shard: _,
    } = core;
    let instance_id = Rc::new(instance_id.map_or_else(OnceCell::new, OnceCell::from));
    let assignments = Rc::new(match standalone {
        Some(shards) => ShardAssignmentsDispatcher::standalone(shards.count, shards.key_sorting),
        None => ShardAssignmentsDispatcher::new(),
    });
    let parts = new_shards(&runtime, &instance_id, &assignments);
    let state = Rc::new(CoreState {
        shards: Shards::new(id, table, parts.new_shard),
        streams: Streams::new(id, inboxes),
        assignments,
        instance_id,
    });
    let mut inbox = pin!(serve_inbox(inbox, Rc::clone(&state)));
    let mut serving = pin!(async {
        let led = match (standalone, &parts.lead) {
            (Some(shards), Some(lead)) => lead_shards(&state, shards.count, lead).await,
            _ => Ok(()),
        };
        let mut served = Vec::new();
        if let Err(error) = led {
            events.send(Event::Refused(Box::new(error)));
        } else {
            served = ports.serve(&runtime, &state, bridge, authority_validation);
            events.send(Event::Done);
        }
        take_steps(&state, steps, served, parts.close, &events).await;
    });
    poll_fn(|cx| {
        if serving.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        inbox.as_mut().poll(cx)
    })
    .await;
}

/// Leads the shards of a standalone server, of the `count` from shard 0, that
/// the table placed on the core of `state`, in the order of their ids, with
/// `lead`, until one fails.
async fn lead_shards<S: Shard>(
    state: &CoreState<S>,
    count: u32,
    lead: &Lead<S>,
) -> Result<(), StartError> {
    for shard in 0..i64::from(count) {
        if let Ok(Some(Place::Here(shard))) = state.shards.ask(shard, false).await {
            lead(shard).await?;
        }
    }
    Ok(())
}

/// Takes each step of the close that comes in `steps`, and tells the control
/// thread once it has, until no more come. The `ports` close in their order, and
/// then `close_shared`.
async fn take_steps<S: Shard>(
    state: &CoreState<S>,
    mut steps: Inbox<Step>,
    mut ports: Vec<GrpcServer>,
    mut close_shared: Option<CloseShared>,
    events: &Sender<Event>,
) {
    while let Some(step) = steps.next().await {
        match step {
            Step::Dispatcher => state.assignments.close(),
            Step::Shards => state.shards.close_running().await,
            Step::Ports => {
                for port in mem::take(&mut ports) {
                    port.close().await;
                }
                if let Some(close) = close_shared.take() {
                    close().await;
                }
            }
        }
        events.send(Event::Done);
    }
}

pub(super) fn shared(provider: SendProvider) -> Rc<dyn AuthenticationProvider> {
    Rc::from(provider as Box<dyn AuthenticationProvider>)
}
