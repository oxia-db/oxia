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

//! Where the documents are, beside the coordinators.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use oxia_async::CancellationToken;
use tokio::sync::{Notify, Semaphore};

use crate::DocumentKind;

/// The documents of a cluster, and who leads, for the coordinators that share it, each with its
/// [`MemoryProvider`](super::MemoryProvider): it stays when one of them ends, and another takes over. A clone
/// is the same store.
///
/// It stands for what is outside of the coordinators, such as the API server of Kubernetes. Each of them runs
/// on a thread of its own, so it has a lock, which is held as long as it takes to read or to replace a value,
/// and no longer: never over a wait, nor as another thread is woken.
///
/// What waits on it goes on in the order in which it came, so that a simulation replays.
#[derive(Clone, Debug)]
pub struct MemoryStore(pub(super) Arc<Shared>);

#[derive(Debug)]
pub(super) struct Shared {
    stored: Mutex<Stored>,
    pub(super) configuration_changed: Notify,
    /// Free while nobody leads.
    pub(super) leadership: Semaphore,
}

#[derive(Debug, Default)]
pub(super) struct Stored {
    configuration: StoredDocument,
    status: StoredDocument,
    pub(super) leader: Option<Leader>,
}

/// A document, as its YAML, so that a coordinator reads back what a provider would store.
#[derive(Debug, Default)]
pub(super) struct StoredDocument {
    pub(super) yaml: String,
    /// From 1, or 0 while there is no document.
    pub(super) version: u64,
}

#[derive(Debug)]
pub(super) struct Leader {
    pub(super) name: String,
    /// Cancelled once it no longer leads, before another one does.
    pub(super) lost: CancellationToken,
}

impl MemoryStore {
    /// A store without documents, where nobody leads.
    #[must_use]
    pub fn new() -> Self {
        MemoryStore(Arc::new(Shared {
            stored: Mutex::default(),
            configuration_changed: Notify::new(),
            leadership: Semaphore::new(1),
        }))
    }

    /// Takes the leadership away from the coordinator that has it, as when its lease expires. The next one
    /// that waits for it gets it.
    pub fn revoke_leadership(&self) {
        let leader = self.lock().leader.take();
        self.free_leadership(leader);
    }

    /// Tells `leader`, if any, which has just been taken out of the store, that it no longer leads, then has
    /// the next one lead.
    pub(super) fn free_leadership(&self, leader: Option<Leader>) {
        if let Some(leader) = leader {
            leader.lost.cancel();
            self.0.leadership.add_permits(1);
        }
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, Stored> {
        // Nothing panics with the lock
        self.0.stored.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl Stored {
    pub(super) fn document(&mut self, kind: DocumentKind) -> &mut StoredDocument {
        match kind {
            DocumentKind::Configuration => &mut self.configuration,
            DocumentKind::Status => &mut self.status,
        }
    }
}
