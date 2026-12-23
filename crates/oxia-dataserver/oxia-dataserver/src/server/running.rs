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
//! The calls that a data server serves on the slot of their shard
use std::convert::Infallible;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use grpc_compio::routing::{RouteRequest, SlotId};
use grpc_compio::server::{
    Router, ServerBridge, Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle,
};
use grpc_compio::transport;
use oxia_auth::{AuthenticationProvider, SendProvider};
use oxia_dscp::assignment::ShardAssignmentsDispatcher;
use oxia_dscp::manifest::Manifest;
use oxia_dsdp::controller::term::TermConfig;
use oxia_rpc::grpc_server::{into_router, listen, server};
use oxia_rt::Runtime;
use oxia_stream::method;
use roble::Fs;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;

use super::error::{StartError, ThreadError};
use super::ports::Port;
use super::slot_parts::Factory;
use crate::router::service::{ControlService, InternalService, PublicService};
use crate::slots::{
    CpSlot, DpSlot, InstanceId, Placed, Shard, StandaloneShards, route_internal_call,
    route_public_call,
};

/// What a server starts with.
pub(crate) struct Plan<S, F: Fs> {
    /// None in a standalone server.
    pub(crate) manifest: Option<Manifest<F>>,
    /// The shards that a standalone server leads, and the configuration of
    /// their terms.
    pub(crate) standalone: Option<(StandaloneShards, TermConfig)>,
    pub(crate) authority_validation: bool,
    /// What makes the shards of each data slot.
    pub(crate) factories: Vec<Factory<S>>,
    /// The public port, on each data slot.
    pub(crate) public: Vec<Port>,
    /// The internal port, on each data slot: none in a standalone server.
    pub(crate) internal: Option<Vec<Port>>,
}

/// Why a server stops by itself.
#[derive(Debug)]
enum Failure {
    /// A task of a slot panicked.
    Panicked(ThreadError),
    /// The control slot of a standalone server failed to start its shards.
    Start(StartError),
}

/// The slots of a server, for the one who started it. Dropped, it closes
/// them, which nothing waits for.
pub(crate) struct Running<S: Shard, F: Fs + 'static> {
    data: SlotsHandle<DpSlot<S, F>>,
    control: SlotHandle<CpSlot<S, F>>,
    /// How each set ended, once it has.
    data_ended: Option<Result<(), transport::Error>>,
    control_ended: Option<Result<(), transport::Error>>,
    failures: UnboundedReceiver<Failure>,
}

/// What each data slot takes once, by the number of the slot.
struct OnePerSlot<T>(Mutex<Vec<Option<T>>>);

impl<T> OnePerSlot<T> {
    fn new(items: Vec<T>) -> Self {
        OnePerSlot(Mutex::new(items.into_iter().map(Some).collect()))
    }

    fn take(&self, slot: SlotId) -> T {
        let mut items = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        items[slot.index()].take().expect("a slot starts once")
    }
}

impl<S: Shard, F: Fs + Send + 'static> Running<S, F> {
    /// Starts the data slots of `plan`, then its control slot, each on a
    /// thread of its own, or on a core of the simulated process.
    pub(crate) fn start(plan: Plan<S, F>) -> Self {
        let Plan {
            manifest,
            standalone,
            authority_validation,
            factories,
            public,
            internal,
        } = plan;
        let count = factories.len();
        let (failed, failures) = unbounded_channel();
        let mail = SlotBridge::<CpSlot<S, F>, DpSlot<S, F>>::new();
        // The calls of the coordinator for the whole server come to the
        // internal port, and cross to the control slot, whose server has no
        // address
        let calls = ServerBridge::new().label("data-to-control");

        let factories = OnePerSlot::new(factories);
        let report = failed.clone();
        let public = OnePerSlot::new(public);
        let link = internal.is_none().then(|| calls.clone());
        let data = Slots::new("data", count)
            .mailbox(move |slot: SlotContext| data_slot(&slot, factories.take(slot.id()), &report))
            .bridge(&mail)
            .add_server(move |slot: SlotContext<DpSlot<S, F>>| {
                let port = public.take(slot.id());
                let link = link.clone();
                async move { Ok(public_server(slot, port, authority_validation, link).await) }
            });
        let data = match internal {
            Some(internal) => {
                let internal = OnePerSlot::new(internal);
                let link = calls.clone();
                data.add_server(move |slot: SlotContext<DpSlot<S, F>>| {
                    let port = internal.take(slot.id());
                    internal_server(slot, port, &link)
                })
            }
            None => data,
        }
        .serve();

        let data_slots = u32::try_from(count).expect("a server has a few slots");
        let control = Slot::new("control")
            .mailbox(move |_: SlotContext| CpSlot::<S, F>::new(data_slots, manifest))
            .bridge(&mail)
            .add_server(move |slot: SlotContext<CpSlot<S, F>>| async move {
                if let Some((shards, config)) = standalone {
                    let started = slot.local().init_standalone(&slot, shards, &config).await;
                    if let Err(error) = started {
                        let message = error.to_string();
                        let _ = failed.send(Failure::Start(error));
                        return Err(message.into());
                    }
                }
                let server = server(&Runtime::compio(), None, None).bridge(&calls);
                Ok(into_router(server, Rc::new(ControlService::new(slot))))
            })
            .serve();
        Running {
            data,
            control,
            data_ended: None,
            control_ended: None,
            failures,
        }
    }

    /// Waits until every slot serves.
    ///
    /// # Errors
    ///
    /// Why the server failed to start: every slot has stopped then.
    pub(crate) async fn started(&mut self) -> Result<(), StartError> {
        let started = {
            let mut data = pin!(self.data.ready());
            let mut control = pin!(self.control.ready());
            let failures = &mut self.failures;
            let (mut data_ready, mut control_ready) = (false, false);
            poll_fn(|cx| {
                if let Poll::Ready(Some(failure)) = failures.poll_recv(cx) {
                    return Poll::Ready(Err(failure.into()));
                }
                for (ready, slots) in [
                    (
                        &mut data_ready,
                        data.as_mut() as Pin<&mut dyn Future<Output = _>>,
                    ),
                    (&mut control_ready, control.as_mut()),
                ] {
                    if !*ready && let Poll::Ready(served) = slots.poll(cx) {
                        *ready = true;
                        if let Err(error) = served {
                            return Poll::Ready(Err(ThreadError::Slots(error).into()));
                        }
                    }
                }
                if data_ready && control_ready {
                    return Poll::Ready(Ok(()));
                }
                Poll::Pending
            })
            .await
        };
        let Err(error) = started else {
            return Ok(());
        };
        self.stop().await;
        // The slot that failed may have said why since
        let failure = self.failures.try_recv();
        Err(failure.map_or(error, StartError::from))
    }

    /// Serves until `closing` ends, then closes the server, in Go's order:
    /// each data slot closes its assignments and its shards, then the public
    /// port and the internal one wait for the calls left. The control slot
    /// ends the streams of the coordinator, which hold the internal port,
    /// meanwhile.
    ///
    /// # Errors
    ///
    /// Why a slot stopped before. The server doesn't close in order then: it
    /// takes a bug, and every slot stops at once.
    pub(crate) async fn serve(
        mut self,
        closing: oneshot::Receiver<Infallible>,
    ) -> Result<(), ThreadError> {
        let mut closing = pin!(closing);
        let mut is_closing = false;
        let failed = poll_fn(|cx| {
            if !is_closing && closing.as_mut().poll(cx).is_ready() {
                is_closing = true;
                self.data.shutdown();
                self.control.shutdown();
            }
            if let Poll::Ready(Some(failure)) = self.failures.poll_recv(cx) {
                return Poll::Ready(Err(ThreadError::from(failure)));
            }
            let ended = self.poll_ended(cx);
            for ended in [&mut self.data_ended, &mut self.control_ended] {
                if let Some(Err(error)) = ended.take_if(|ended| ended.is_err()) {
                    *ended = Some(Ok(()));
                    return Poll::Ready(Err(ThreadError::Slots(error)));
                }
            }
            ended.map(Ok)
        })
        .await;
        let Err(error) = failed else {
            return Ok(());
        };
        self.stop().await;
        let failure = self.failures.try_recv();
        Err(failure.map_or(error, ThreadError::from))
    }

    /// Stops every slot at once, and waits for them.
    async fn stop(&mut self) {
        self.data.shutdown_with_grace(Duration::ZERO);
        self.control.shutdown_with_grace(Duration::ZERO);
        poll_fn(|cx| self.poll_ended(cx)).await;
    }

    /// Ready once both sets have ended.
    fn poll_ended(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.data_ended.is_none()
            && let Poll::Ready(ended) = Pin::new(&mut self.data).poll(cx)
        {
            self.data_ended = Some(ended);
        }
        if self.control_ended.is_none()
            && let Poll::Ready(ended) = Pin::new(&mut self.control).poll(cx)
        {
            self.control_ended = Some(ended);
        }
        if self.data_ended.is_some() && self.control_ended.is_some() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// The state of the data slot of `slot`, whose shards `factory` makes. The
/// first of its tasks that panics is told to `failed`: a shard may be
/// half-updated, and the server stops.
fn data_slot<S: Shard, F: Fs + 'static>(
    slot: &SlotContext,
    factory: Factory<S>,
    failed: &UnboundedSender<Failure>,
) -> DpSlot<S, F> {
    let thread = format!("{}-{}", slot.slots_name(), slot.id());
    let failed = failed.clone();
    let crash = Rc::new(crate::slots::Crash::default());
    let crashed = Rc::clone(&crash);
    let runtime = Runtime::compio_reporting(move |message| {
        crashed.set();
        let _ = failed.send(Failure::Panicked(ThreadError::Panicked { thread, message }));
    });
    let assignments = Rc::new(ShardAssignmentsDispatcher::new());
    let instance_id = InstanceId::default();
    let parts = runtime.watch(|| factory(&runtime, &instance_id, &assignments));
    DpSlot::new(runtime, crash, assignments, instance_id, parts)
}

/// The server of the public port on `slot`. Without an internal port, the
/// server is standalone: the port waits for the shards to lead, and has the
/// `link` of the control slot, which no call crosses.
async fn public_server<S: Shard, F: Fs + 'static>(
    slot: SlotContext<DpSlot<S, F>>,
    port: Port,
    validate_authority: bool,
    link: Option<ServerBridge>,
) -> Router {
    let state = slot.local();
    state.connect(&slot);
    if link.is_some() {
        while !state.assignments().initialized() {
            state.assignments().changed().await;
        }
    }
    let routed = slot.clone();
    let mut server = with_port(state.runtime(), port).route_by(
        Placed::new(slot.clone(), method::Port::Public),
        move |request: &RouteRequest<'_>| {
            route_public_call(routed.local(), validate_authority, request)
        },
    );
    if let Some(link) = &link {
        server = server.bridge(link);
    }
    into_router(
        server,
        Rc::new(PublicService::new(slot, validate_authority)),
    )
}

/// The server of the internal port on `slot`, whose calls for the whole server
/// cross `link`.
fn internal_server<S: Shard, F: Fs + 'static>(
    slot: SlotContext<DpSlot<S, F>>,
    port: Port,
    link: &ServerBridge,
) -> Router {
    slot.local().connect(&slot);
    let routed = slot.clone();
    let server = with_port(slot.local().runtime(), port)
        .route_by(
            Placed::new(slot.clone(), method::Port::Internal),
            move |request: &RouteRequest<'_>| route_internal_call(routed.local(), request),
        )
        .bridge(link);
    into_router(server, Rc::new(InternalService::new(slot)))
}

fn with_port(runtime: &Runtime, port: Port) -> transport::Server {
    let authentication = port.authentication.map(shared);
    listen(server(runtime, port.tls, authentication), port.socket)
}

fn shared(provider: SendProvider) -> Rc<dyn AuthenticationProvider> {
    Rc::from(provider as Box<dyn AuthenticationProvider>)
}

impl From<Failure> for StartError {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Panicked(error) => error.into(),
            Failure::Start(error) => error,
        }
    }
}

impl From<Failure> for ThreadError {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Panicked(error) => error,
            Failure::Start(_) => unreachable!("a server that serves has started"),
        }
    }
}

/// Called once a server stops by itself, if it does.
type OnFailure = Box<dyn FnOnce() + Send>;

/// Whether a server has stopped by itself, and what to call then.
#[derive(Clone, Default)]
pub(super) struct FailureHook(Arc<Mutex<Hook>>);

#[derive(Default)]
enum Hook {
    #[default]
    None,
    Set(OnFailure),
    Failed,
}

impl FailureHook {
    /// Has `hook` called once the server fails: now, if it has.
    pub(super) fn set(&self, hook: OnFailure) {
        let mut current = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(*current, Hook::Failed) {
            drop(current);
            hook();
        } else {
            *current = Hook::Set(hook);
        }
    }

    pub(super) fn fail(&self) {
        let mut current = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let hook = std::mem::replace(&mut *current, Hook::Failed);
        drop(current);
        if let Hook::Set(hook) = hook {
            hook();
        }
    }
}

impl std::fmt::Debug for FailureHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailureHook").finish_non_exhaustive()
    }
}
