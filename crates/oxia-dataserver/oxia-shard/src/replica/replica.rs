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

//! This member's copy of a shard.

use oxia_async::{CancellationToken, Tasks};
use roble::Fs;

use super::{Applying, Storage};

/// This member's copy of a shard: its log and its database, and the task that applies the
/// committed entries of the one to the other. While it runs, nothing else changes the database.
/// Every role with a term has one.
///
/// It belongs to its role, and the next one makes another: the answers that it gives are of
/// the proposals of its term.
pub(crate) struct Replica<F: Fs, R> {
    storage: Storage<F, R>,
    tasks: Tasks,
}

impl<F: Fs + 'static, R: 'static> Replica<F, R> {
    /// The copy that `applying` works on, which goes on to apply the entries as they are
    /// committed, in the context `ctx`.
    pub(crate) fn new(ctx: CancellationToken, applying: Applying<F, R>) -> Self {
        let storage = applying.storage().clone();
        let tasks = Tasks::new(storage.env.config.runtime.clone(), ctx);
        tasks.spawn(applying.run(tasks.ctx().clone()));
        Replica { storage, tasks }
    }

    /// The log and the database.
    pub(crate) fn storage(&self) -> &Storage<F, R> {
        &self.storage
    }

    /// Ends the task, after the entry that it applies, if it applies one, and gives back the log
    /// and the database, for the next role.
    pub(crate) async fn close(self) -> Storage<F, R> {
        self.tasks.close().await;
        self.storage
    }
}
