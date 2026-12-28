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

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use oxia_async::CancellationToken;
use tokio::sync::{Notify, Semaphore};

use crate::DocumentKind;

/// The documents of a cluster, and who leads, for the coordinators that share it, each with its
/// [`MemoryProvider`](super::MemoryProvider): it stays when one of them ends, and another takes over. A clone
/// is the same store.
///
/// What waits on it goes on in the order in which it came, so that a simulation replays.
#[derive(Clone, Debug)]
pub struct MemoryStore(pub(super) Rc<Shared>);

#[derive(Debug)]
pub(super) struct Shared {
    pub(super) configuration: Stored,
    pub(super) status: Stored,
    pub(super) configuration_changed: Notify,
    /// Free while nobody leads.
    pub(super) leadership: Semaphore,
    pub(super) leader: RefCell<Option<Leader>>,
}

/// A document, as its YAML, so that a coordinator reads back what a provider would store.
#[derive(Debug, Default)]
pub(super) struct Stored {
    pub(super) yaml: RefCell<String>,
    /// From 1, or 0 while there is no document.
    pub(super) version: Cell<u64>,
}

#[derive(Debug)]
pub(super) struct Leader {
    pub(super) name: String,
    /// Cancelled once it no longer leads.
    pub(super) lost: CancellationToken,
}

impl MemoryStore {
    /// A store without documents, where nobody leads.
    #[must_use]
    pub fn new() -> Self {
        MemoryStore(Rc::new(Shared {
            configuration: Stored::default(),
            status: Stored::default(),
            configuration_changed: Notify::new(),
            leadership: Semaphore::new(1),
            leader: RefCell::new(None),
        }))
    }

    /// Takes the leadership away from the coordinator that has it, as when its lease expires. The next one
    /// that waits for it gets it.
    pub fn revoke_leadership(&self) {
        if let Some(leader) = self.0.leader.take() {
            leader.lost.cancel();
            self.0.leadership.add_permits(1);
        }
    }

    pub(super) fn stored(&self, kind: DocumentKind) -> &Stored {
        match kind {
            DocumentKind::Configuration => &self.0.configuration,
            DocumentKind::Status => &self.0.status,
        }
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}
