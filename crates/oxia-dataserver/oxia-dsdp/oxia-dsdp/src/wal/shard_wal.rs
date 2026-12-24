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

//! The log of a shard, and the offsets that the shard tells it.

use std::cell::RefCell;
use std::fmt;
use std::io;
use std::rc::Rc;
use std::sync::Arc;

use buffa::Message;
use fanwal::{Append, CommitWatch, EntryMeta, Log};
use oxia_proto::replication::LogEntry;

use crate::error::WalError;

/// The offset of no entry, as Go's `InvalidOffset`.
pub const INVALID_OFFSET: i64 = -1;

/// The log of a shard: a handle, which its clones share.
///
/// The shard sets the offset that its database applied, which the log trims up
/// to, and the one that a quorum committed, below which the log never drops an
/// entry. The log reads both when it opens, and discards a damaged tail past
/// the committed one only.
#[derive(Clone)]
pub struct ShardWal {
    log: Log,
    applied: CommitWatch,
    quorum: CommitWatch,
    /// The cause of the failure of the log, which its hooks set.
    failure: Rc<RefCell<Option<Arc<io::Error>>>>,
    max_entry_size: usize,
}

impl fmt::Debug for ShardWal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardWal")
            .field("first_offset", &self.log.first_offset())
            .field("head", &self.log.head())
            .field("applied", &self.applied.get())
            .field("quorum", &self.quorum.get())
            .field("failed", &self.failure.borrow().is_some())
            .finish()
    }
}

impl ShardWal {
    pub(super) fn new(
        log: Log,
        applied: CommitWatch,
        quorum: CommitWatch,
        failure: Rc<RefCell<Option<Arc<io::Error>>>>,
        max_entry_size: usize,
    ) -> Self {
        ShardWal {
            log,
            applied,
            quorum,
            failure,
            max_entry_size,
        }
    }

    /// The log.
    #[must_use]
    pub fn log(&self) -> &Log {
        &self.log
    }

    /// The offset of the first entry, or [`INVALID_OFFSET`] when there is
    /// none.
    #[must_use]
    pub fn first_offset(&self) -> i64 {
        if self.is_empty() {
            INVALID_OFFSET
        } else {
            to_offset(self.log.first_offset())
        }
    }

    /// The offset of the last durable entry, or [`INVALID_OFFSET`] when there
    /// is none. The entries appended after it are not durable yet.
    #[must_use]
    pub fn last_offset(&self) -> i64 {
        if self.is_empty() {
            INVALID_OFFSET
        } else {
            to_offset(self.log.head()) - 1
        }
    }

    /// The offset that the next durable entry gets.
    #[must_use]
    pub fn head(&self) -> i64 {
        to_offset(self.log.head())
    }

    /// Whether the log holds no entry.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.log.first_offset() >= self.log.head()
    }

    /// The size of the largest entry, encoded, that the log appends.
    #[must_use]
    pub fn max_entry_size(&self) -> usize {
        self.max_entry_size
    }

    /// The offset that the database applied: the log trims the entries up to
    /// it. An applied entry is committed, so the committed offset moves with
    /// it. Neither ever goes back.
    pub fn set_applied(&self, offset: i64) {
        if let Ok(offset) = u64::try_from(offset) {
            self.quorum.set(offset);
            self.applied.set(offset);
        }
    }

    /// The offset that a quorum committed, and that the log holds: a
    /// truncation or a recovery never drops an entry up to it.
    pub fn set_committed(&self, offset: i64) {
        if let Ok(offset) = u64::try_from(offset) {
            self.quorum.set(offset);
        }
    }

    /// The offset that a quorum committed, as the log knows it.
    #[must_use]
    pub fn committed(&self) -> i64 {
        self.quorum.get().map_or(INVALID_OFFSET, to_offset)
    }

    /// Why the log stopped, if it did: every call fails from then on, and
    /// only a new log goes on.
    #[must_use]
    pub fn failure(&self) -> Option<Arc<io::Error>> {
        self.failure.borrow().clone()
    }

    /// Fails with the cause once the log stopped.
    ///
    /// # Errors
    ///
    /// [`WalError::Log`] with [`fanwal::Error::Failed`].
    pub fn check(&self) -> Result<(), WalError> {
        match &*self.failure.borrow() {
            Some(cause) => Err(WalError::Log(fanwal::Error::Failed(Arc::clone(cause)))),
            None => Ok(()),
        }
    }

    /// Appends `entry`, encoded in `buf`: the future resolves once it is
    /// durable, to the offset that the log gave it and its CRC. The entries
    /// get their offsets in the order of the appends.
    pub fn append(&self, entry: &LogEntry, buf: &mut Vec<u8>) -> Append {
        buf.clear();
        entry.encode(buf);
        self.log.append(buf)
    }

    /// Drops the entries after `last_safe_offset`.
    ///
    /// # Errors
    ///
    /// [`fanwal::Error::BelowCommit`] when that drops an entry that a quorum
    /// committed: a bug of the caller. [`fanwal::Error::OutOfRange`] past the
    /// head, and the failures of the log.
    pub async fn truncate_after(&self, last_safe_offset: i64) -> Result<(), WalError> {
        let head = u64::try_from(last_safe_offset + 1).unwrap_or(0);
        let truncated = self.log.truncate(head).await;
        self.observe(truncated)
    }

    /// Closes the log: its trimming stops, and it writes what is appended.
    ///
    /// # Errors
    ///
    /// The failures of the log.
    pub async fn close(self) -> Result<(), WalError> {
        Ok(self.log.close().await?)
    }

    /// Closes the log and removes its files: a crash leaves the whole log or
    /// none.
    ///
    /// # Errors
    ///
    /// The failures of the log, and of the file system: then
    /// [`WalFactory::remove`](super::WalFactory::remove) removes it.
    pub async fn delete(self) -> Result<(), WalError> {
        Ok(self.log.delete().await?)
    }

    /// The CRC of the record of the entry of `offset`, once its append
    /// resolved to `appended`.
    ///
    /// # Errors
    ///
    /// The error of the append, and [`WalError::Misplaced`] when the log put
    /// the entry at another offset: an append before it failed.
    pub fn appended_crc(
        &self,
        appended: Result<EntryMeta, fanwal::Error>,
        offset: i64,
    ) -> Result<u32, WalError> {
        let meta = self.observe(appended)?;
        let actual = to_offset(meta.offset);
        if actual != offset {
            return Err(WalError::Misplaced {
                expected: offset,
                actual,
            });
        }
        Ok(meta.checksum.unwrap_or_default())
    }

    /// The result of a call of the log, which keeps the cause of a failure
    /// that stopped it: the hooks report it too, but later.
    pub(super) fn observe<T>(&self, result: Result<T, fanwal::Error>) -> Result<T, WalError> {
        if let Err(fanwal::Error::Failed(cause)) = &result {
            self.failure
                .borrow_mut()
                .get_or_insert_with(|| Arc::clone(cause));
        }
        Ok(result?)
    }
}

/// An offset of fanwal as an offset of the shard.
pub(super) fn to_offset(offset: u64) -> i64 {
    i64::try_from(offset).unwrap_or(i64::MAX)
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/wal/shard_wal.rs"]
pub mod tests;
