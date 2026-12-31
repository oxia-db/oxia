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

//! The health of a data server: what makes it unavailable, and available again.

use std::pin::pin;
use std::rc::Rc;
use std::time::Instant;

use oxia_coord_metadata::MetadataProvider;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::io::oxia::proto::v1::DataServerState;
use oxia_proto::replication::{HandshakeRequest, HandshakeStatus};
use tracing::{info, warn};

use super::DataServerController;
use crate::error::CtlError;
use crate::rpc::{CoordinationProvider, HealthWatch};

#[cfg(test)]
#[path = "../test/dataserver/health.rs"]
mod tests;

/// Why a data server that answers is unavailable.
const NOT_SERVING: &str = "it says that it doesn't serve";

impl<P: MetadataProvider, C: CoordinationProvider> DataServerController<P, C> {
    /// Follows what the data server says of its health: one that closes says that it no longer serves, and
    /// the watch of one that dies breaks at once. One that restarts may answer the probe that follows, so the owner
    /// hears of it once the watch answers again.
    pub(super) async fn watch_health(self: Rc<Self>) {
        let mut back_off = None;
        let mut is_broken = false;
        loop {
            let error = match self.rpc.watch_health(&self.identity).await {
                Ok(watch) => loop {
                    // It may wait for days: what counts is the epoch as the answer comes. An answer that is
                    // there already as the availability changes came before the change
                    let mut answer = pin!(watch.next_status());
                    let (epoch, answer) = loop {
                        let epoch = self.epoch.get();
                        tokio::select! {
                            biased;
                            answer = &mut answer => break (epoch, answer),
                            () = self.availability_changed.notified() => {}
                        }
                    };
                    match answer {
                        Ok(ServingStatus::SERVING) => {
                            back_off = None;
                            self.become_available(epoch).await;
                            if std::mem::take(&mut is_broken) {
                                self.listener.maybe_restarted(&self.name);
                            }
                        }
                        Ok(_) => self.become_unavailable(epoch, NOT_SERVING),
                        Err(error) => {
                            is_broken = true;
                            self.verify_health().await;
                            break error;
                        }
                    }
                },
                Err(error) => error,
            };
            let waits = back_off.get_or_insert_with(|| self.policy.retry_waits());
            let retry_after = waits.next().unwrap_or_default();
            warn!(
                data_server = self.name,
                %error,
                ?retry_after,
                "Failed to watch the health of the data server"
            );
            oxia_rt::sleep(retry_after).await;
        }
    }

    /// Probes the data server, whose watch broke. That says little: the watch breaks as the data server
    /// dies, and also under load while it is healthy. One that is dead refuses the probe, and is
    /// unavailable at once. One that is only slow is left to [`ping_health`](Self::ping_health), as is one
    /// whose probe was cancelled.
    async fn verify_health(&self) {
        let epoch = self.epoch.get();
        match self.check_health().await {
            Ok(ServingStatus::SERVING) => {
                self.become_available(epoch).await;
                // The watch may only be opened again after a while
                self.listener.maybe_restarted(&self.name);
            }
            Ok(_) => self.become_unavailable(epoch, NOT_SERVING),
            Err(error @ (CtlError::DeadlineExceeded | CtlError::CallCancelled)) => {
                warn!(
                    data_server = self.name,
                    %error,
                    "Data server didn't answer after its health watch broke"
                );
            }
            Err(error) => self.become_unavailable(epoch, &error.to_string()),
        }
    }

    /// Probes the data server periodically. One that says that it doesn't serve is unavailable at once, and
    /// one that doesn't answer after a few failures in a row: a busy data server misses a probe. It is then
    /// probed less and less often, until it answers.
    pub(super) async fn ping_health(self: Rc<Self>) {
        let mut back_off = None;
        let (mut epoch, mut failures) = (0, 0);
        loop {
            let started = Instant::now();
            // The failures of before a change don't count after it
            if epoch != self.epoch.get() {
                (epoch, failures) = (self.epoch.get(), 0);
            }
            let failure = match self.check_health().await {
                Ok(ServingStatus::SERVING) => {
                    back_off = None;
                    self.become_available(epoch).await;
                    if std::mem::take(&mut failures) > 0 {
                        self.listener.maybe_restarted(&self.name);
                    }
                    None
                }
                Ok(_) => Some(NOT_SERVING.to_owned()),
                Err(error) => {
                    failures += 1;
                    let threshold = self.policy.failure_threshold;
                    warn!(
                        data_server = self.name,
                        failures,
                        threshold,
                        %error,
                        "Data server didn't answer a health probe"
                    );
                    (failures >= threshold).then(|| error.to_string())
                }
            };
            let Some(reason) = failure else {
                oxia_rt::sleep_until(started + self.policy.interval).await;
                continue;
            };
            self.become_unavailable(epoch, &reason);
            let waits = back_off.get_or_insert_with(|| self.policy.retry_waits());
            oxia_rt::sleep(waits.next().unwrap_or_default()).await;
        }
    }

    /// What the data server answers to a probe.
    async fn check_health(&self) -> Result<ServingStatus, CtlError> {
        let check = self.rpc.check_health(&self.identity);
        let answer = oxia_rt::timeout(self.policy.timeout, check).await;
        answer.unwrap_or(Err(CtlError::DeadlineExceeded))
    }

    /// Makes the data server available, which said at `epoch` that it serves: first a handshake binds it to
    /// the cluster, one at a time, and says which features it supports. If it fails, the next answer that
    /// the data server serves tries again.
    async fn become_available(&self, epoch: u64) {
        if epoch != self.epoch.get() || self.is_available.get() || self.is_handshaking.get() {
            return;
        }
        self.is_handshaking.set(true);
        let request = HandshakeRequest {
            instance_id: self.instance_id.clone().into_bytes(),
            ..Default::default()
        };
        let handshake = self.rpc.handshake(&self.identity, &request);
        let answer = oxia_rt::timeout(self.policy.timeout, handshake).await;
        self.is_handshaking.set(false);
        let response = match answer.unwrap_or(Err(CtlError::DeadlineExceeded)) {
            Ok(response) => response,
            Err(error) => {
                warn!(data_server = self.name, %error, "Failed to handshake with the data server");
                return;
            }
        };
        if response.status != HandshakeStatus::HANDSHAKE_STATUS_BOUND
            && response.status != HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND
        {
            let status = response.status;
            warn!(
                data_server = self.name,
                ?status,
                "Data server isn't bound to this cluster"
            );
            return;
        }

        // It is still unavailable: only a handshake changes that, and there was no other
        let features = response.features_supported;
        let known = self.features.replace(features.clone());
        self.set_available(true);
        info!(data_server = self.name, "Data server is available");
        if known != features {
            self.listener.features_discovered(&self.name);
        }
    }

    /// Makes the data server unavailable, which failed at `epoch` for this `reason`, and tells the owner, also if it was
    /// unavailable before.
    fn become_unavailable(&self, epoch: u64, reason: &str) {
        if epoch != self.epoch.get() {
            return;
        }
        if !self.is_available.get() {
            self.listener.keeps_failing(&self.name);
            return;
        }
        warn!(
            data_server = self.name,
            reason, "Data server is unavailable"
        );
        self.set_available(false);
        self.failed_health_checks.inc();
        self.listener.became_unavailable(&self.name);
    }

    fn set_available(&self, is_available: bool) {
        self.is_available.set(is_available);
        // The first change is that of its first handshake
        if is_available && self.epoch.get() > 0 {
            self.back_since.set(Some(Instant::now()));
        }
        self.epoch.set(self.epoch.get() + 1);
        let is_running = self.state.get() == DataServerState::DATA_SERVER_STATE_RUNNING;
        self.running_gauge
            .record(i64::from(is_available && is_running));
        self.availability_changed.notify_waiters();
    }
}
