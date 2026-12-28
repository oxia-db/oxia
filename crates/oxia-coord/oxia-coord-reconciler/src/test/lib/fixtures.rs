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

//! A cluster that leads, with its reconciler.

use std::ops::Deref;
use std::rc::Rc;

use oxia_async::CancellationToken;
use oxia_coord_ctl::cluster::tests::fixtures::{FaultyProvider, Fixture, Leader};
use oxia_coord_ctl::rpc::tests::FakeDataServers;
use oxia_coord_metadata::Metadata;

use crate::Reconciler;

/// The cluster of a coordinator that leads, and its reconciler.
pub(crate) struct Reconciled {
    pub(crate) leader: Leader,
    pub(crate) reconciler: Rc<Reconciler<FaultyProvider, FakeDataServers>>,
}

impl Deref for Reconciled {
    type Target = Leader;

    fn deref(&self) -> &Leader {
        &self.leader
    }
}

impl Reconciled {
    /// Closes the reconciler, then the cluster, as the leadership of a coordinator does.
    pub(crate) async fn close(self) {
        self.reconciler.close().await;
        drop(self.reconciler);
        self.leader.close().await;
    }
}

/// The cluster of a coordinator that leads, with its reconciler.
pub(crate) async fn lead(fixture: &Fixture) -> Reconciled {
    let metadata = fixture.standby("coordinator-0").await;
    take_over(fixture, metadata).await
}

/// The same, for a coordinator that takes over while the configuration can't be read.
pub(crate) async fn lead_without_config(fixture: &Fixture) -> Reconciled {
    let metadata = fixture.standby("coordinator-0").await;
    fixture.faults.is_config_broken.set(true);
    take_over(fixture, metadata).await
}

/// The cluster of the coordinator of `metadata`, with its reconciler, once it leads.
pub(crate) async fn take_over(
    fixture: &Fixture,
    metadata: Rc<Metadata<FaultyProvider>>,
) -> Reconciled {
    metadata.become_leader().await.unwrap();
    start(fixture, metadata)
}

/// The cluster of the coordinator of `metadata`, which leads, with its reconciler.
pub(crate) fn start(fixture: &Fixture, metadata: Rc<Metadata<FaultyProvider>>) -> Reconciled {
    let leader = fixture.start(metadata);
    let reconciler = Reconciler::new(
        CancellationToken::new(),
        Rc::clone(&leader.cluster),
        Rc::clone(&leader.metadata),
        fixture.periods.retry,
    );
    Reconciled { leader, reconciler }
}
