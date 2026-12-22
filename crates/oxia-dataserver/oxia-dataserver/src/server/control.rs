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
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::mpsc;
use std::task::Poll;
use std::{io, iter, thread};

use grpc_compio::routing::Slot;
use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{AuthOptions, ProviderError, SendProvider, new_authentication_provider};
use oxia_rpc::grpc_server::BridgeEnd;
use oxia_rt::Runtime;
use roble::{FileFs, Fs};
use tokio::sync::oneshot;

use crate::manifest::Manifest;
use crate::option::{Options, ServerOptions};
use crate::router::inbox::{Inbox, Sender, ToCore, inbox};
use crate::router::no_shard::serve_coordinator;
use crate::router::service::crosses_to_control;
use crate::router::shards::Shard;
use crate::router::stream::CoreId;
use crate::router::table::{ShardTable, ToControl};
use oxia_db::kvstore;

use super::control_server::{CONTROL_ADDRESS, ControlPort, ControlServer, control_server};
use super::core_parts::{Factory, NewShards};
use super::core_task::{Core, Ports, TcpPorts, spawn_core};
use super::error::StartError;
use super::standalone_shards::StandaloneShards;
use super::threads::both;

/// What the control thread tells [`Server::start`](super::Server::start) of the start.
pub(super) enum Started {
    /// Every core serves.
    Serving(Cores),
    /// The server couldn't start, and has started no core.
    Failed(StartError),
    /// A core stopped as it started, which stopped the others.
    CoreStopped(Cores),
    /// A core of a standalone server failed to lead a shard: the server has
    /// closed.
    Refused(Cores, StartError),
}

/// The cores of a server, and its ports.
pub(super) struct Cores {
    pub(super) public_port: u16,
    /// 0 in a standalone server, which has none.
    pub(super) internal_port: u16,
    /// The thread of each core.
    pub(super) threads: Vec<thread::JoinHandle<io::Result<()>>>,
}

/// The control thread: it starts the server, and runs it with the services
/// of the control thread, the table of the shards and what the coordinator
/// asks, until they all end.
pub(super) async fn run_control<S: Shard>(
    runtime: Runtime,
    options: Options,
    cleanup_snapshots: bool,
    standalone: Option<StandaloneShards>,
    factories: Vec<Factory<S>>,
    report: mpsc::Sender<Started>,
    closing: oneshot::Receiver<Infallible>,
) {
    let (server, cores, services) =
        match Running::start(&runtime, options, cleanup_snapshots, standalone, factories).await {
            Ok(started) => started,
            Err(error) => {
                // `start_threads` waits for the report: it can't fail
                let _ = report.send(Started::Failed(error));
                return;
            }
        };
    // The services run in the main future of the thread, not as tasks:
    // compio-executor 0.1 aborts the process when a thread that unwinds wakes
    // a task of another thread, as a core that panics does once it drops the
    // last sender to a service. The main future, it wakes through the driver
    both(server.run(cores, report, closing), services).await;
}

/// The server, as the control thread runs it. Dropped, it stops every core at
/// once, in the middle of a step of the close or not: the services of the
/// control thread then end once the cores have.
pub(super) struct Running {
    /// To each core, in their order.
    cores: Vec<CoreControl>,
    /// What the cores tell the control thread.
    events: Inbox<Event>,
    /// To the table of the shards, which closes on a letter, and ends once
    /// no core has one either.
    table: Sender<ToControl>,
    /// The server of the calls that cross to the control thread, but in a
    /// standalone server.
    control: Option<ControlServer>,
}

/// What the control thread has of a core.
struct CoreControl {
    /// Stops the core once dropped, in the middle of a step of the close or
    /// not.
    _stop: oneshot::Sender<Infallible>,
    /// The steps of the close, which the core takes as they come.
    steps: Sender<Step>,
}

impl Running {
    /// Opens the `MANIFEST`, configures the TLS and the authentication of the
    /// ports, binds them, and starts the threads of the cores. With the
    /// services of the control thread, which end once no core, and nothing of
    /// the control thread, can send them a letter.
    ///
    /// A `standalone` server has neither the `MANIFEST` nor the internal port,
    /// and its table places its shards before any core asks for one.
    async fn start<S: Shard>(
        runtime: &Runtime,
        options: Options,
        cleanup_snapshots: bool,
        standalone: Option<StandaloneShards>,
        factories: Vec<Factory<S>>,
    ) -> Result<(Running, Cores, Pin<Box<dyn Future<Output = ()>>>), StartError> {
        let dir = &options.storage.database.dir;
        if cleanup_snapshots {
            let cleanup = kvstore::cleanup_snapshots(&FileFs, dir);
            cleanup.await.map_err(StartError::Snapshots)?;
        }
        let manifest = match standalone {
            Some(_) => None,
            None => Some(Manifest::open(FileFs, dir).await?),
        };
        // Go configures and binds the internal port first. A port that fails
        // drops the sockets of the other, which frees it
        let ServerOptions {
            public, internal, ..
        } = &options.server;
        let count = options.server.cores();
        let mut control_port = None;
        let (internal_tls, internal_auth, internal) = match standalone {
            Some(_) => (
                None,
                iter::repeat_with(|| None).take(count.get()).collect(),
                iter::repeat_with(|| None).take(count.get()).collect(),
            ),
            None => {
                let tls = internal.tls.try_into_server_tls_conf()?;
                let mut auth = providers(runtime, &internal.auth, count.get() + 1).await?;
                let sockets = oxia_http::bind("internal", &internal.bind_address, count).await?;
                let control =
                    oxia_http::bind("control", CONTROL_ADDRESS, NonZeroUsize::MIN).await?;
                control_port = control.into_iter().next().map(|socket| ControlPort {
                    socket,
                    auth: auth.pop().flatten(),
                });
                (tls, auth, sockets.into_iter().map(Some).collect::<Vec<_>>())
            }
        };
        let public_tls = public.tls.try_into_server_tls_conf()?;
        let public_auth = providers(runtime, &public.auth, count.get()).await?;
        let public = oxia_http::bind("public", &public.bind_address, count).await?;
        let public_port = port(&public);
        let internal_port = internal[0].as_ref().map_or(0, |socket| {
            let address = socket.local_addr();
            address.expect("a bound socket has an address").port()
        });

        let ports = iter::zip(public, internal).zip(iter::zip(public_auth, internal_auth));
        let ports = ports.map(
            move |((public, internal), (public_auth, internal_auth))| TcpPorts {
                public,
                public_tls: public_tls.clone(),
                public_auth,
                internal,
                internal_tls: internal_tls.clone(),
                internal_auth,
            },
        );
        let parts = iter::zip(factories, ports);
        let (running, threads, services) = Running::with_cores(
            runtime,
            &options,
            manifest,
            control_port,
            standalone,
            parts,
            spawn_core,
        );
        let cores = Cores {
            public_port,
            internal_port,
            threads,
        };
        Ok((running, cores, services))
    }

    pub(super) fn with_cores<S, F, N, P, H>(
        runtime: &Runtime,
        options: &Options,
        manifest: Option<Manifest<F>>,
        control_port: Option<ControlPort>,
        standalone: Option<StandaloneShards>,
        parts: impl ExactSizeIterator<Item = (N, P)>,
        mut spawn: impl FnMut(Core<S, N, P>, oneshot::Receiver<Infallible>) -> H,
    ) -> (Running, Vec<H>, Pin<Box<dyn Future<Output = ()>>>)
    where
        S: Shard,
        F: Fs + 'static,
        N: NewShards<S>,
        P: Ports,
    {
        let count = parts.len();
        let (senders, inboxes): (Vec<_>, Vec<_>) = iter::repeat_with(inbox).take(count).unzip();
        let (table, questions) = inbox();
        let (coordinator, requests) = inbox();
        let (events_sender, events) = inbox();
        let instance_id = manifest
            .as_ref()
            .and_then(|manifest| manifest.instance_id().map(str::to_owned));
        let placed = standalone.map_or(0, |standalone| standalone.count);
        let control_instance_id = Rc::new(
            instance_id
                .clone()
                .map_or_else(OnceCell::new, OnceCell::from),
        );
        let (bridge, control) = match control_port {
            Some(port) => {
                let (bridge, control) =
                    control_server(runtime, port, coordinator, &control_instance_id);
                (Some(bridge), Some(control))
            }
            None => (None, None),
        };
        let inboxes_of_cores = senders.clone();
        let services = Box::pin(both(
            serve_table(senders.clone(), questions, placed),
            async move {
                if let Some(manifest) = manifest {
                    serve_coordinator(requests, manifest, inboxes_of_cores, control_instance_id)
                        .await;
                }
            },
        ));
        let mut slots = Slot::group(u32::try_from(count).expect("checked: the cores fit a u32"));
        let mut controls = Vec::with_capacity(count);
        let mut handles = Vec::with_capacity(count);
        for (id, (own, (new_shards, ports))) in iter::zip(0.., iter::zip(inboxes, parts)) {
            let (stop, stopped) = oneshot::channel();
            let (steps, steps_inbox) = inbox();
            let core = Core {
                id: CoreId(id),
                inbox: own,
                inboxes: senders.clone(),
                table: table.clone(),
                bridge: bridge.as_ref().map(|bridge| {
                    let slot = slots.next().expect("checked: a slot for each core");
                    BridgeEnd::crossing(slot, bridge.clone(), crosses_to_control)
                }),
                instance_id: instance_id.clone(),
                authority_validation: options.feature_flags.is_authority_validation_enabled(),
                standalone,
                new_shards,
                ports,
                steps: steps_inbox,
                events: events_sender.clone(),
                shard: PhantomData,
            };
            handles.push(spawn(core, stopped));
            controls.push(CoreControl { _stop: stop, steps });
        }
        let running = Running {
            cores: controls,
            events,
            table,
            control,
        };
        (running, handles, services)
    }

    /// Reports the start of the `cores` to `start_threads`, which waits for
    /// it: once each one serves, or once one has stopped, which stops the
    /// others, or once each one has led its shards, or failed to, which
    /// closes the server. Then serves until `closing` ends, closes the
    /// server, and stops it.
    async fn run(
        mut self,
        cores: Cores,
        report: mpsc::Sender<Started>,
        closing: oneshot::Receiver<Infallible>,
    ) {
        match self.started().await {
            Err(Stopped) => {
                drop(self);
                let _ = report.send(Started::CoreStopped(cores));
                return;
            }
            Ok(Some(error)) => {
                let _ = self.close().await;
                drop(self);
                let _ = report.send(Started::Refused(cores, error));
                return;
            }
            Ok(None) => {}
        }
        let _ = report.send(Started::Serving(cores));
        // A core that stops ends the close early: the server stops either way
        let _ = self.serve(closing).await;
    }

    /// Waits for each core to serve, or to have failed to lead a shard of a
    /// standalone server: the first such failure, in the order they come.
    pub(super) async fn started(&mut self) -> Result<Option<StartError>, Stopped> {
        let mut refused = None;
        for _ in &self.cores {
            match self.events.next().await {
                Some(Event::Done) => {}
                Some(Event::Refused(error)) => {
                    refused.get_or_insert(*error);
                }
                Some(Event::Ended) | None => return Err(Stopped),
            }
        }
        Ok(refused)
    }

    /// Serves until `closing` ends, then closes the server.
    ///
    /// # Errors
    ///
    /// Once a core stops, before the close or in the middle of it.
    pub(super) async fn serve(
        &mut self,
        closing: oneshot::Receiver<Infallible>,
    ) -> Result<(), Stopped> {
        self.wait(closing).await?;
        self.close().await
    }

    /// Closes the server as Go's `Close` does: in steps, which every core
    /// takes before the next one starts.
    ///
    /// # Errors
    ///
    /// Once a core stops in the middle of it.
    async fn close(&mut self) -> Result<(), Stopped> {
        if let Some(control) = &mut self.control {
            control.closing = None;
        }
        self.step(Step::Dispatcher).await?;
        self.close_table().await?;
        self.step(Step::Shards).await?;
        self.step(Step::Ports).await?;
        // Once the internal port of every core has closed: no call crosses
        if let Some(control) = self.control.take() {
            control.server.close().await;
        }
        Ok(())
    }

    /// Waits for `closing` to end, unless a core stops first.
    async fn wait(&mut self, mut closing: oneshot::Receiver<Infallible>) -> Result<(), Stopped> {
        let mut event = pin!(self.events.next());
        poll_fn(|cx| {
            if Pin::new(&mut closing).poll(cx).is_ready() {
                return Poll::Ready(Ok(()));
            }
            // Only a core that stops tells anything meanwhile
            event.as_mut().poll(cx).map(|_| Err(Stopped))
        })
        .await
    }

    /// Has each core take `step`, and waits for all of them to have.
    async fn step(&mut self, step: Step) -> Result<(), Stopped> {
        for core in &self.cores {
            core.steps.send(step);
        }
        self.each_core().await
    }

    /// Waits for each core to tell that it has done what it was to: that it
    /// has taken a step.
    async fn each_core(&mut self) -> Result<(), Stopped> {
        for _ in &self.cores {
            match self.events.next().await {
                Some(Event::Done | Event::Refused(_)) => {}
                Some(Event::Ended) | None => return Err(Stopped),
            }
        }
        Ok(())
    }

    /// Closes the table of the shards, and waits for it to have closed the
    /// copy of each core.
    async fn close_table(&mut self) -> Result<(), Stopped> {
        let channels = iter::repeat_with(oneshot::channel).take(self.cores.len());
        let (closed, copies): (Vec<_>, Vec<_>) = channels.unzip();
        self.table.send(ToControl::Close { closed });
        for copy in copies {
            // A core that has stopped has dropped it
            copy.await.map_err(|_| Stopped)?;
        }
        Ok(())
    }
}

/// What a core tells the control thread.
pub(super) enum Event {
    /// It has done what the control thread waits for: it serves, or it has
    /// taken a step of the close.
    Done,
    /// It has failed to lead a shard of a standalone server, and serves no
    /// port: it takes the steps of the close.
    Refused(Box<StartError>),
    /// Its thread has ended, or unwinds.
    Ended,
}

/// A core has stopped.
pub(super) struct Stopped;

/// A step of the close, which each core takes once every core has taken the
/// one before.
#[derive(Debug, Clone, Copy)]
pub(super) enum Step {
    /// The dispatcher of the assignments closes, which ends the health checks
    /// and the streams of the assignments.
    Dispatcher,
    /// The shards that the core runs close, one at a time, which ends their
    /// calls. The table has closed the copy of each core.
    Shards,
    /// The public port closes, and then the internal one: each waits for its
    /// calls to end. Then what the shards shared closes: the connections of
    /// their leaders to their followers.
    Ports,
}

async fn providers(
    runtime: &Runtime,
    options: &AuthOptions,
    count: usize,
) -> Result<Vec<Option<SendProvider>>, ProviderError> {
    if !options.is_enabled() {
        return Ok(iter::repeat_with(|| None).take(count).collect());
    }
    let client = HttpClient::system();
    let mut providers = Vec::with_capacity(count);
    for _ in 0..count {
        match new_authentication_provider(runtime, &client, options).await {
            Ok(provider) => providers.push(Some(provider)),
            Err(error) => {
                tracing::error!(?options, %error, "Failed to init authentication provider");
                return Err(error);
            }
        }
    }
    Ok(providers)
}

/// Serves the table of the shards with the `questions` of the cores, whose
/// inboxes are `inboxes`, until no core can ask one. The table first places
/// the `placed` shards from shard 0, those of a standalone server.
async fn serve_table(inboxes: Vec<Sender<ToCore>>, questions: Inbox<ToControl>, placed: u32) {
    let mut table = ShardTable::new(inboxes);
    for shard in 0..i64::from(placed) {
        table.open(shard);
    }
    questions.run(|letter| table.take(letter)).await;
}

/// The port that `sockets` listen on, which [`oxia_http::bind`] bound for
/// one address.
fn port(sockets: &[TcpListener]) -> u16 {
    let address = sockets[0].local_addr();
    address.expect("a bound socket has an address").port()
}
