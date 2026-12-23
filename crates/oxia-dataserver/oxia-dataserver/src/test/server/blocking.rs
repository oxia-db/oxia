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
use std::sync::mpsc;
use std::thread;

use oxia_rt::Runtime;
use roble::Fs;
use tokio::sync::oneshot;

use super::super::{Server, SlotError, StartError};
use crate::option::Options;
use crate::rpc::rpc_provider::ReplicationRpc;

/// A server on a thread of its own, for the tests that aren't on compio.
pub(crate) struct Blocking {
    ports: Ports,
    close: oneshot::Sender<()>,
    thread: thread::JoinHandle<Result<(), SlotError>>,
}

struct Ports {
    public: u16,
    internal: u16,
    metrics: Option<u16>,
}

impl Blocking {
    pub(crate) fn start(options: Options) -> Result<Self, StartError> {
        Self::run(move || Server::start(options))
    }

    /// Runs the server that `start` starts, until it is closed.
    pub(crate) fn run<F, R, Started>(
        start: impl FnOnce() -> Started + Send + 'static,
    ) -> Result<Self, StartError>
    where
        F: Fs + Clone + Send + Sync + 'static,
        R: ReplicationRpc + 'static,
        Started: Future<Output = Result<Server<F, R>, StartError>>,
    {
        let (close, mut closing) = oneshot::channel();
        let (report, reported) = mpsc::channel();
        let failed = report.clone();
        let thread = thread::spawn(move || {
            let served = Runtime::block_on_compio(|_| async move {
                let mut server = match start().await {
                    Ok(server) => server,
                    Err(error) => {
                        report.send(Err(error)).unwrap();
                        return Ok(());
                    }
                };
                let ports = Ports {
                    public: server.public_port(),
                    internal: server.internal_port(),
                    metrics: server.metrics_port(),
                };
                report.send(Ok(ports)).unwrap();
                {
                    let mut failed = std::pin::pin!(server.wait_failed());
                    let stopped = std::future::poll_fn(|cx| {
                        use std::task::Poll;
                        if let Poll::Ready(error) = failed.as_mut().poll(cx) {
                            return Poll::Ready(Some(error));
                        }
                        std::pin::Pin::new(&mut closing).poll(cx).map(|_| None)
                    });
                    if let Some(error) = stopped.await {
                        return Err(error);
                    }
                }
                server.close().await
            });
            served.unwrap_or_else(|error| {
                failed.send(Err(error.into())).unwrap();
                Ok(())
            })
        });
        let ports = reported.recv().unwrap()?;
        Ok(Blocking {
            ports,
            close,
            thread,
        })
    }

    pub(crate) fn public_port(&self) -> u16 {
        self.ports.public
    }

    pub(crate) fn internal_port(&self) -> u16 {
        self.ports.internal
    }

    pub(crate) fn metrics_port(&self) -> Option<u16> {
        self.ports.metrics
    }

    /// Waits until the server stops by itself, and returns why.
    pub(crate) fn wait_failed(self) -> SlotError {
        let failed = self.thread.join().unwrap().unwrap_err();
        drop(self.close);
        failed
    }

    /// Closes the server, and returns why it stopped, if it stopped before.
    pub(crate) fn close(self) -> Result<(), SlotError> {
        // Fails if the server has stopped
        let _ = self.close.send(());
        self.thread.join().unwrap()
    }
}

impl std::fmt::Debug for Blocking {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Blocking").finish_non_exhaustive()
    }
}
