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

//! The documents of the coordinators, as those of Kubernetes: over a network, and with a leadership that is a
//! lease.

use std::any::Any;
use std::mem::ManuallyDrop;
use std::sync::Arc;
use std::time::Duration;

use compio_sim::rand::below;
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{
    Document, DocumentKind, MemoryProvider, MetadataProvider, Version, Versioned,
};
use oxia_ds_server::CancellationToken;
use oxia_proto::io::oxia::proto::v1::ClusterStatus;

use super::record::{Link, Record, Step};

#[cfg(test)]
#[path = "../test/coordinators/documents.rs"]
mod tests;

/// How long the leadership of a coordinator that is gone lasts, as the Lease of Kubernetes.
pub(super) const LEASE: Duration = Duration::from_secs(15);

/// How long a coordinator that can't renew its lease leads on, by its own clock: it stops before another one
/// starts.
const RENEW_DEADLINE: Duration = Duration::from_secs(12);

/// How long a request may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a request, or its answer, is under way at most, in microseconds.
const LATENCY_MICROS: u64 = 5_000;

/// The documents of a [`MemoryStore`](oxia_coord_metadata::MemoryStore), for one coordinator, which reaches them over
/// a network. A store that is applied can fail all the same, if its answer is lost.
pub(super) struct RemoteDocuments {
    coordinator: usize,
    record: Arc<Record>,
    /// Never dropped: it would give up the leadership, and that of a coordinator that dies lasts until its lease
    /// expires, which the harness sees to.
    documents: ManuallyDrop<MemoryProvider>,
    closed: CancellationToken,
}

impl RemoteDocuments {
    pub(super) fn new(coordinator: usize, record: Arc<Record>, documents: MemoryProvider) -> Self {
        RemoteDocuments {
            coordinator,
            record,
            documents: ManuallyDrop::new(documents),
            closed: CancellationToken::new(),
        }
    }

    /// Waits until the link of the coordinator `is` as asked.
    async fn wait_link(&self, is: impl Fn(Link) -> bool) {
        self.record
            .wait(|state| is(state.links[self.coordinator]))
            .await;
    }

    /// The way of a request, or of its answer.
    async fn travel(&self) -> Result<(), MetadataError> {
        oxia_rt::sleep(Duration::from_micros(below(LATENCY_MICROS))).await;
        // The clock of a paused coordinator says nothing: what it sent waits for as long as it is
        self.wait_link(|link| link != Link::Paused).await;
        let connected = self.wait_link(Link::reaches_documents);
        let arrived = oxia_rt::timeout(REQUEST_TIMEOUT, connected).await;
        arrived.map_err(|_| MetadataError::ProviderFailed("the documents don't answer".to_owned()))
    }
}

impl MetadataProvider for RemoteDocuments {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        self.travel().await?;
        let is_broken =
            D::KIND == DocumentKind::Configuration && self.record.lock().is_config_broken;
        let loaded = if is_broken {
            // What someone left of it
            Err(D::from_yaml("servers: [").expect_err("it isn't YAML"))
        } else {
            self.documents.load().await
        };
        self.travel().await?;
        loaded
    }

    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        self.travel().await?;
        let status = (document as &dyn Any).downcast_ref::<ClusterStatus>();
        if let Some(status) = status {
            self.record
                .step(self.coordinator, Step::Store(status))
                .await;
        }
        let stored = self.documents.store(document, version).await;
        if let (Some(status), Ok(_)) = (status, &stored) {
            self.record
                .step(self.coordinator, Step::Stored(status))
                .await;
        }
        self.travel().await?;
        stored
    }

    async fn config_changed(&self) {
        loop {
            self.wait_link(Link::reaches_documents).await;
            tokio::select! {
                biased;
                () = self.documents.config_changed() => return,
                () = self.wait_link(|link| !link.reaches_documents()) => {}
            }
        }
    }

    async fn become_leader(&self) -> Result<(), MetadataError> {
        loop {
            tokio::select! {
                biased;
                () = self.closed.cancelled() => return Err(MetadataError::Closed),
                () = self.wait_link(Link::reaches_documents) => {}
            }
            // Or it asks again for the lease that it has
            let is_new = tokio::select! {
                biased;
                () = self.documents.leadership_lost() => true,
                () = std::future::ready(()) => false,
            };
            tokio::select! {
                biased;
                () = self.closed.cancelled() => return Err(MetadataError::Closed),
                () = self.wait_link(|link| !link.reaches_documents()) => {}
                leads = self.documents.become_leader() => {
                    leads?;
                    if is_new {
                        self.record.change(|state| state.leases += 1);
                    }
                    return Ok(());
                }
            }
        }
    }

    async fn leadership_lost(&self) {
        let told = async {
            self.documents.leadership_lost().await;
            self.wait_link(|link| link == Link::Connected).await;
        };
        let expired = async {
            loop {
                self.wait_link(|link| link == Link::CutOff).await;
                let back = self.wait_link(|link| link != Link::CutOff);
                if oxia_rt::timeout(RENEW_DEADLINE, back).await.is_err() {
                    return;
                }
            }
        };
        tokio::select! {
            biased;
            () = told => {}
            () = expired => {}
        }
    }

    fn leader(&self) -> Option<String> {
        self.documents.leader()
    }

    /// One that is cut off can't give up its leadership, which expires.
    async fn close(&self) {
        self.closed.cancel();
        if self.travel().await.is_ok() {
            self.documents.close().await;
        }
    }
}
