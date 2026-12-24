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
//! it creates again: none from the install of a snapshot to the first entry
//! that the leader sends after it, which creates it again at its offset,
//! chained after the CRC that the leader sends with it.
//!
//! The follower and its replication stream share it, in a
//! `RefCell<Option<Log>>`; neither holds a borrow across a wait.

use std::cell::RefCell;

use fanwal::{Buffer, CommitWatch, Log};

use crate::error::WalError;
use crate::wal::{self, INVALID_OFFSET, LogStart, ShardHooks, ShardLog, WalOptions};

/// The log, unless a snapshot deleted it.
pub(in crate::controller::follow) fn current_log(log: &RefCell<Option<Log>>) -> Option<Log> {
    log.borrow().clone()
}

/// The offset of the last durable entry of `log`, or [`INVALID_OFFSET`].
pub(in crate::controller::follow) fn last_offset(log: &RefCell<Option<Log>>) -> i64 {
    log.borrow()
        .as_ref()
        .map_or(INVALID_OFFSET, ShardLog::last_offset)
}

/// The log for the entry of `offset`, which a leader sends with the CRC of the
/// entry before it, `previous_crc`, after the database applied the entries up
/// to `commit_offset`. A log that holds no entry, or none after a snapshot
/// deleted it, opens at `offset`, chained after `previous_crc`: the follower
/// has neither the entry before nor its CRC. An empty log at `offset` opens
/// again with it, as fanwal seeds the chain of an empty log at each open; one
/// at another offset is deleted first.
pub(in crate::controller::follow) async fn start_log(
    log: &RefCell<Option<Log>>,
    (options, buffer): (&WalOptions, &Buffer),
    hooks: &ShardHooks,
    (applied, quorum): (&CommitWatch, &CommitWatch),
    start: LogStart,
) -> Result<Log, WalError> {
    let current = log.borrow_mut().take();
    match current {
        Some(current) if !ShardLog::is_empty(&current) => {
            *log.borrow_mut() = Some(current.clone());
            return Ok(current);
        }
        Some(current) if current.head_offset() == start.next_offset => current.close().await?,
        Some(current) => {
            // A failed log may not delete itself: its directory goes all the
            // same
            let _ = current.delete().await;
            wal::remove(options, hooks.namespace(), hooks.shard()).await?;
        }
        None => wal::remove(options, hooks.namespace(), hooks.shard()).await?,
    }
    let opened = wal::open(options, buffer, hooks.clone(), start, applied, quorum).await?;
    *log.borrow_mut() = Some(opened.clone());
    Ok(opened)
}

/// Deletes `log`, as a snapshot replaces it: the follower has none until the
/// next entry.
///
/// # Errors
///
/// The file system failed: the log is gone all the same, and the next
/// [`start_log`] removes what is left of it.
pub(in crate::controller::follow) async fn delete_log(
    log: &RefCell<Option<Log>>,
    options: &WalOptions,
    hooks: &ShardHooks,
) -> Result<(), WalError> {
    let current = log.borrow_mut().take();
    if let Some(current) = current
        && current.delete().await.is_ok()
    {
        return Ok(());
    }
    wal::remove(options, hooks.namespace(), hooks.shard()).await
}

/// Closes `log`.
///
/// # Errors
///
/// The failures of the log.
pub(in crate::controller::follow) async fn close_log(
    log: &RefCell<Option<Log>>,
) -> Result<(), WalError> {
    let current = log.borrow_mut().take();
    match current {
        Some(current) => Ok(current.close().await?),
        None => Ok(()),
    }
}
