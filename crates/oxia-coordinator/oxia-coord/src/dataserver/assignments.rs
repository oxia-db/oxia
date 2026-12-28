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

//! The assignments of the shards that a data server gets.

use std::pin::pin;
use std::rc::Rc;

use oxia_backoff::backoff::new_back_off;
use oxia_coord_metadata::MetadataProvider;
use oxia_error::ProtocolError;
use tracing::{debug, warn};

use super::DataServerController;
use crate::error::CoordinatorError;
use crate::rpc::{AssignmentsStream, CoordinationProvider};

#[cfg(test)]
#[path = "../test/dataserver/assignments.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> DataServerController<P, C> {
    /// Keeps a stream open to the data server while it is available, and sends each version of the
    /// assignments on it, the latest first.
    pub(super) async fn push_assignments(self: Rc<Self>) {
        // A short one, unlike that of the health: a data server that is back refuses every client until it
        // has its assignments
        let mut back_off = new_back_off();
        loop {
            // It refuses the stream until a handshake binds it: the first assignments come right after
            loop {
                let changed = self.availability_changed.notified();
                if self.is_available.get() {
                    break;
                }
                changed.await;
            }
            let error = match self.rpc.push_shard_assignments(&self.identity).await {
                Ok(stream) => {
                    let mut assignments = self.assignments.clone();
                    let mut sent = None;
                    // Without it, nothing tells that the data server restarted until the next assignments
                    let mut ended = pin!(stream.ended());
                    loop {
                        let latest = tokio::select! {
                            biased;
                            error = &mut ended => break error,
                            latest = assignments.next() => latest,
                        };
                        if sent.as_ref() == Some(&latest) {
                            continue;
                        }
                        if let Err(error) = stream.send(&latest).await {
                            break error;
                        }
                        back_off = new_back_off();
                        sent = Some(latest);
                    }
                }
                Err(error) => error,
            };
            let retry_after = back_off.next().unwrap_or_default();
            if let CoordinatorError::CallRefused(ProtocolError::NotInitialized) = error {
                debug!(
                    data_server = self.name,
                    ?retry_after,
                    "The data server isn't ready for the assignments"
                );
            } else {
                warn!(
                    data_server = self.name,
                    %error,
                    ?retry_after,
                    "Failed to send the assignments to the data server"
                );
            }
            oxia_rt::sleep(retry_after).await;
        }
    }
}
