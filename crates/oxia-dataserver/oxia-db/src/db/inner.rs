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

//! What a database shares with its readers.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use roble::Fs;

use super::InProgress;
use super::term::Term;
use crate::kvstore::Kv;
use crate::notifications::Tracker;

/// The target of the logs of the operations, which the filters on them name: the
/// crate, whichever file they are in.
pub(super) const LOG_TARGET: &str = "oxia_db";

/// The offset of no log entry: the last applied to a database that applied
/// none, as Go's `wal.InvalidOffset`. It is also the version id of the records
/// that the database writes for itself.
pub const INVALID_OFFSET: i64 = -1;

/// The key of the offset of the last log entry that the database applied.
pub(crate) const COMMIT_OFFSET_KEY: &[u8] = b"__oxia/commit-offset";

/// The key of the version id of the last put that the database applied.
pub(crate) const LAST_VERSION_ID_KEY: &[u8] = b"__oxia/last-version-id";

/// What a database shares with its readers: its store, and what they need of
/// its changes.
///
/// The [`Db`](super::Db) alone changes it, and sets each field once the store
/// has the change: a read that runs while a change waits on the store sees the
/// records as they were before it. The fields are cells, as the database is
/// used from one thread, and nothing holds a borrow of them across a wait.
#[derive(Debug)]
pub(crate) struct Inner<F: Fs> {
    pub(crate) kv: Kv<F>,
    pub(crate) shard: i64,
    /// The offset of the last entry applied, or [`INVALID_OFFSET`]: the next
    /// one is at the offset after it.
    pub(super) applied_offset: Cell<i64>,
    /// The term recorded last, once the store made it durable.
    pub(crate) term: RefCell<Term>,
    /// The tracker of the notification batches: the writes give it the batches
    /// they commit, and it ends the readers when it drops, with the database.
    pub(crate) notifications_tracker: Tracker,
    /// The reads in progress that the database ends as it closes, if they last
    /// longer than `close_grace`. Each adds itself, and leaves as it ends.
    pub(super) in_progress: Rc<InProgress>,
    pub(super) close_grace: Duration,
}

impl<F: Fs> Inner<F> {
    /// Its store. The rest is dropped, which ends the readers of its notifications.
    pub(super) fn into_kv(self) -> Kv<F> {
        self.kv
    }
}
