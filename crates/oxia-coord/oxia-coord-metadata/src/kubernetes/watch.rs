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

//! The watch of a `ConfigMap`, which tells that the operators changed the configuration.

use std::rc::Rc;

use futures_util::StreamExt;
use oxia_async::CancellationToken;
use oxia_backoff::backoff::new_back_off;
use oxia_rt::sleep;
use tokio::select;
use tokio::sync::Notify;
use tracing::warn;

use super::client::{Client, REQUEST_TIMEOUT, WATCH_DURATION, failed, within};
use super::objects::WatchEvent;
use crate::error::MetadataError;

#[cfg(test)]
#[path = "../test/kubernetes/watch.rs"]
mod tests;

/// A watch of a `ConfigMap`: a response that stays open, with a line of JSON for each event.
#[derive(Debug)]
pub(super) struct ConfigMapWatch {
    /// The request, for the errors.
    what: String,
    response: cyper::Response,
    /// What came of the lines that aren't complete.
    received: Vec<u8>,
}

impl ConfigMapWatch {
    /// The watch that `response` answers `what` with.
    pub fn new(what: String, response: cyper::Response) -> Self {
        Self {
            what,
            response,
            received: Vec::new(),
        }
    }

    /// Waits for the next events, which are one change to whoever reads the `ConfigMap` after them, or
    /// returns `None` once the API server ended the watch.
    ///
    /// # Errors
    ///
    /// The connection failed, or was silent for longer than the watch was to last, or the API server says
    /// that the watch failed.
    pub async fn next(&mut self) -> Result<Option<()>, MetadataError> {
        loop {
            let (what, response) = (&self.what, &mut self.response);
            let chunk = within(what, WATCH_DURATION + REQUEST_TIMEOUT, async {
                let chunk = response.next().await.transpose();
                chunk.map_err(|error| failed(what, &error))
            });
            let Some(chunk) = chunk.await? else {
                return Ok(None);
            };
            self.received.extend_from_slice(&chunk);
            let Some(last) = self.received.iter().rposition(|byte| *byte == b'\n') else {
                continue;
            };
            for line in self.received[..last].split(|byte| *byte == b'\n') {
                let event: WatchEvent =
                    serde_json::from_slice(line).map_err(|error| failed(&self.what, &error))?;
                if event.kind == "ERROR" {
                    return Err(MetadataError::ProviderFailed(format!(
                        "{}: {}",
                        self.what, event.object.message
                    )));
                }
            }
            self.received.drain(..=last);
            return Ok(Some(()));
        }
    }
}

/// The worker that watches the `ConfigMap` `name` until `ctx` ends, and notifies `changed` after each
/// change. It opens the watch again once it ends, and notifies then too, as the `ConfigMap` may have
/// changed meanwhile.
pub(super) async fn watch_config(
    ctx: CancellationToken,
    client: Rc<Client>,
    name: String,
    changed: Rc<Notify>,
) {
    let mut waits = new_back_off();
    loop {
        let opened = select! {
            biased;
            () = ctx.cancelled() => return,
            opened = client.watch_config_map(&name) => opened,
        };
        let ended = match opened {
            Ok(mut watch) => {
                waits = new_back_off();
                changed.notify_one();
                loop {
                    select! {
                        biased;
                        () = ctx.cancelled() => return,
                        event = watch.next() => match event {
                            Ok(Some(())) => changed.notify_one(),
                            Ok(None) => break Ok(()),
                            Err(error) => break Err(error),
                        },
                    }
                }
            }
            Err(error) => Err(error),
        };
        if let Err(error) = ended {
            warn!(%error, "The watch of the cluster configuration failed, opening it again");
        }
        select! {
            biased;
            () = ctx.cancelled() => return,
            () = sleep(waits.next().unwrap_or_default()) => {}
        }
    }
}
