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

use std::cell::{Cell, RefCell};
use std::error::Error;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use compio_sim::machine::{self, Datacenter, Machine};
use compio_sim::process::{self, Process};
use http::HeaderMap;
use oxia_ds_server::{CancellationToken, Lifecycle};
use oxia_rpc::client::ClientPool;
use oxia_rt::{sleep, spawn, timeout};
use tokio::sync::oneshot;

const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

/// How long a server may take to answer, or to fail: far longer than any does.
const START_LIMIT: Duration = Duration::from_secs(600);

/// A machine for one server, with its process while it runs: a data server or a
/// coordinator, which fails with `E`.
pub(super) struct Host<E> {
    pub(super) machine: Machine,
    /// Its server has the scenario's leave to panic, and does as it opens a store
    /// ([`SimFileFs`](crate::fs::SimFileFs)).
    pub(super) fails: Arc<AtomicBool>,
    running: RefCell<Option<Running<E>>>,
}

/// The process of a server that runs. Dropped, it has the server close.
struct Running<E> {
    process: Process,
    ctx: CancellationToken,
    /// Resolves once the server has closed, whoever ended it, or its process has.
    closed: oneshot::Receiver<Result<(), E>>,
}

impl<E> Drop for Running<E> {
    fn drop(&mut self) {
        self.ctx.cancel();
    }
}

impl<E: Error + 'static> Host<E> {
    /// The machine `name`, without a server.
    pub(super) fn new(name: String, datacenter: Datacenter) -> Self {
        Host {
            machine: machine::add(name, datacenter),
            fails: Arc::default(),
            running: RefCell::default(),
        }
    }

    /// The address of `port` on the machine.
    pub(super) fn address(&self, port: u16) -> String {
        SocketAddr::new(self.machine.ip(), port).to_string()
    }

    pub(super) fn is_running(&self) -> bool {
        self.running.borrow().is_some()
    }

    /// Runs the server that `new` makes in its context, as a new process of
    /// `cores` cores, and waits until its `ports` answer.
    ///
    /// # Errors
    ///
    /// Why the server doesn't start. Its process has then ended.
    pub(super) async fn start<S>(
        &self,
        cores: NonZeroUsize,
        ports: [u16; 2],
        new: impl FnOnce(CancellationToken) -> S,
    ) -> Result<(), E>
    where
        S: Lifecycle<Error = E> + 'static,
    {
        let name = self.machine.name();
        assert!(!self.is_running(), "{name} runs already");
        let ctx = CancellationToken::new();
        let server = new(ctx.clone());
        let addresses = ports.map(|port| self.address(port));
        let (starts, started) = oneshot::channel();
        let (closes, closed) = oneshot::channel();
        self.fails.store(false, Ordering::Relaxed);
        let fails = Arc::clone(&self.fails);
        let main = Rc::new(Cell::new(Some((server, addresses, starts, closes))));
        // A process boots its main again only on a restart, which the harness
        // doesn't do: a crashed server starts as a new process
        let process = process::Builder::new(name)
            .cores(cores.get())
            .machine(self.machine)
            .spawn(move || {
                let (main, fails) = (main.take(), Arc::clone(&fails));
                async move {
                    let main = main.expect("a process boots once");
                    let (mut server, addresses, starts, closes) = main;
                    let serving = spawn(async move {
                        server.bootstrap().await?;
                        server.close().await
                    });
                    // From its own machine, which no partition of the network cuts from it
                    let answer = async {
                        while !(serving.is_finished() || serve(&addresses).await) {
                            sleep(Duration::from_millis(1)).await;
                        }
                    };
                    let answered = timeout(START_LIMIT, answer).await;
                    answered.expect("a server answers, or fails to start");
                    if !serving.is_finished() {
                        let _ = starts.send(());
                    }
                    match serving.await {
                        Ok(ended) => drop(closes.send(ended)),
                        Err(_) => assert!(fails.load(Ordering::Relaxed), "a server doesn't panic"),
                    }
                }
            });
        if started.await.is_err() {
            return closed
                .await
                .expect("a server's process says why it fails to start");
        }
        *self.running.borrow_mut() = Some(Running {
            process,
            ctx,
            closed,
        });
        Ok(())
    }

    /// Closes the server as its process would on a signal, if it runs.
    pub(super) async fn close(&self) {
        let running = self.running.borrow_mut().take();
        if let Some(mut running) = running {
            running.ctx.cancel();
            // At once if its process ended
            let _ = (&mut running.closed).await;
            process::kill(running.process);
        }
    }

    /// Kills the process of the server, as `kill -9` would, if it runs.
    pub(super) fn kill(&self) {
        if let Some(running) = self.running.borrow_mut().take() {
            process::kill(running.process);
        }
    }
}

/// Whether the servers on `addresses` answer a health check.
async fn serve(addresses: &[String]) -> bool {
    let pool = ClientPool::new(None, None);
    let timeout = Some(Duration::from_secs(1));
    for address in addresses {
        let client = pool.client(address).expect("an address is a valid one");
        let checked = client.invoke(HEALTH_CHECK, Bytes::new(), HeaderMap::new(), timeout);
        if checked.await.is_err() {
            return false;
        }
    }
    true
}
