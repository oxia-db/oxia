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

//! The log of a follower, which a snapshot deletes, and the first entry after
//! it creates again.

use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;

use crate::error::WalError;
use crate::wal::{FlushDatabase, INVALID_OFFSET, LogStart, ShardWal, WalFactory};

/// The log of a follower: none from the install of a snapshot, which deletes
/// it, to the first entry that the leader sends after it, which creates it
/// again at its offset, chained after the CRC that the leader sends with it.
///
/// The follower owns it; its replication stream appends to it. Neither holds a
/// borrow across a wait.
pub(in crate::controller::follow) struct FollowerWal<D> {
    factory: Rc<WalFactory>,
    namespace: String,
    shard: i64,
    flush: D,
    log: RefCell<Option<ShardWal>>,
}

impl<D> fmt::Debug for FollowerWal<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FollowerWal")
            .field("shard", &self.shard)
            .field("log", &self.log.borrow())
            .finish_non_exhaustive()
    }
}

impl<D: FlushDatabase + Clone + 'static> FollowerWal<D> {
    /// Opens the log of `shard` of `namespace`, whose database applied the
    /// entries up to `commit_offset`.
    pub(in crate::controller::follow) async fn open(
        factory: Rc<WalFactory>,
        namespace: &str,
        shard: i64,
        commit_offset: i64,
        flush: D,
    ) -> Result<Self, WalError> {
        let log = factory
            .open(
                namespace,
                shard,
                LogStart::after(commit_offset),
                flush.clone(),
            )
            .await?;
        Ok(FollowerWal {
            factory,
            namespace: namespace.to_owned(),
            shard,
            flush,
            log: RefCell::new(Some(log)),
        })
    }

    /// The log, unless a snapshot deleted it.
    pub(in crate::controller::follow) fn get(&self) -> Option<ShardWal> {
        self.log.borrow().clone()
    }

    /// The offset of the last durable entry, or [`INVALID_OFFSET`].
    pub(in crate::controller::follow) fn last_offset(&self) -> i64 {
        self.log
            .borrow()
            .as_ref()
            .map_or(INVALID_OFFSET, ShardWal::last_offset)
    }

    /// The log, for the entry of `offset`, which a leader sends with the CRC
    /// of the entry before it, `previous_crc`, after the database applied the
    /// entries up to `commit_offset`. A log that holds no entry, or none after
    /// a snapshot deleted it, opens at `offset`, chained after
    /// `previous_crc`: the follower has neither the entry before nor its CRC.
    /// An empty log at `offset` opens again with it, as fanwal seeds the chain
    /// of an empty log at each open; one at another offset is deleted first.
    pub(in crate::controller::follow) async fn start_at(
        &self,
        commit_offset: i64,
        offset: i64,
        previous_crc: Option<u32>,
    ) -> Result<ShardWal, WalError> {
        let log = self.log.borrow_mut().take();
        match log {
            Some(log) if !log.is_empty() => {
                *self.log.borrow_mut() = Some(log.clone());
                return Ok(log);
            }
            Some(log) if log.head() == offset => log.close().await?,
            Some(log) => {
                // A failed log may not delete itself: its directory goes all
                // the same
                let _ = log.delete().await;
                self.factory.remove(&self.namespace, self.shard).await?;
            }
            None => self.factory.remove(&self.namespace, self.shard).await?,
        }
        let start = LogStart {
            commit_offset,
            next_offset: offset,
            previous_crc: Some(previous_crc.unwrap_or_default()),
        };
        let log = self
            .factory
            .open(&self.namespace, self.shard, start, self.flush.clone())
            .await?;
        *self.log.borrow_mut() = Some(log.clone());
        Ok(log)
    }

    /// Deletes the log, as a snapshot replaces it: the follower has none until
    /// the next entry.
    ///
    /// # Errors
    ///
    /// The file system failed: the log is gone all the same, and the next
    /// [`start_at`](Self::start_at) removes what is left of it.
    pub(in crate::controller::follow) async fn delete(&self) -> Result<(), WalError> {
        let log = self.log.borrow_mut().take();
        match log {
            Some(log) => match log.delete().await {
                Ok(()) => Ok(()),
                Err(_) => self.factory.remove(&self.namespace, self.shard).await,
            },
            None => self.factory.remove(&self.namespace, self.shard).await,
        }
    }

    /// Closes the log.
    ///
    /// # Errors
    ///
    /// The failures of the log.
    pub(in crate::controller::follow) async fn close(&self) -> Result<(), WalError> {
        let log = self.log.borrow_mut().take();
        match log {
            Some(log) => log.close().await,
            None => Ok(()),
        }
    }
}
