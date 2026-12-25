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

//! The leader's log: replaying it into the database, and reading its head.

use std::io;
use std::rc::{Rc, Weak};

use buffa::{Message, MessageView};
use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use oxia_proto::proto::{LogEntryValue, WriteRequests};
use oxia_proto::replication::{EntryId, LogEntryView};
use roble::Fs;

use super::leader_controller::LeaderController;
use crate::controller::lead::WrapperUpdateCallback;
use crate::error::LeaderError;
use crate::error::{StateMachineError, WalError};
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::statemachine::apply_log_entry;
use crate::wal::{FlushDatabase, INVALID_OFFSET, ShardLog, set_applied};
use fanwal::Log;
use oxia_db::{Db, DbError, INVALID_TERM};

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Applies to the database the durable entries of the log after
    /// `commit_offset`, the last one it applied, as Go's
    /// `applyAllEntriesIntoDB`.
    pub(super) async fn apply_all_entries(&self, commit_offset: i64) -> Result<(), LeaderError> {
        let last = self.wal.last_offset();
        if last <= commit_offset {
            return Ok(());
        }
        let first = u64::try_from(commit_offset + 1).unwrap_or(0);
        let mut cursor = self.wal.cursor(first).map_err(WalError::from)?;
        let mut callback = WrapperUpdateCallback::default();
        let mut response = WriteResponse::default();
        for offset in commit_offset + 1..=last {
            let entry = cursor
                .next()
                .await
                .map_err(WalError::from)?
                .ok_or(WalError::Log(fanwal::Error::Closed))?;
            let view =
                LogEntryView::decode_view(&entry).map_err(StateMachineError::InvalidEntry)?;
            if view.offset != offset {
                // The log refuses such an append; one written before it did may hold
                // it, after an append that failed and a crash
                return Err(WalError::Misplaced {
                    expected: view.offset,
                    actual: offset,
                }
                .into());
            }
            response.clear();
            let checksum =
                apply_log_entry(&*self.db()?, &view, &mut callback, &mut response).await?;
            self.applied_offset.set(offset);
            set_applied(&self.applied, &self.quorum, offset);
            if let Some(checksum) = checksum {
                let crc = entry.meta().checksum.unwrap_or_default();
                self.metrics.record_checksums(checksum, crc);
            }
        }
        Ok(())
    }

    pub(super) async fn log_state(&self) -> Result<(EntryId, i64), LeaderError> {
        log_state(Some(&self.wal), &*self.db()?).await
    }

    pub(super) async fn last_entry_id(&self) -> Result<EntryId, LeaderError> {
        Ok(self.wal.last_entry_id().await?)
    }
}

/// The head of the log, and the commit offset of the database, as Go's
/// `GetLogState`: with an empty log, or none, the head is at the commit
/// offset, of no term. A follower reports them for its election too.
pub(crate) async fn log_state<F, E>(wal: Option<&Log>, db: &Db<F>) -> Result<(EntryId, i64), E>
where
    F: Fs,
    E: From<WalError> + From<DbError>,
{
    let commit_offset = db.read_commit_offset().await?;
    let mut head = match wal {
        Some(wal) => wal.last_entry_id().await?,
        None => invalid_entry_id(),
    };
    if head.offset == INVALID_OFFSET && commit_offset != INVALID_OFFSET {
        head = EntryId {
            term: INVALID_TERM,
            offset: commit_offset,
            ..EntryId::default()
        };
    }
    Ok((head, commit_offset))
}

/// The id of no entry, as Go's `InvalidEntryId`.
pub(super) fn invalid_entry_id() -> EntryId {
    EntryId {
        term: INVALID_TERM,
        offset: INVALID_OFFSET,
        ..EntryId::default()
    }
}

pub(super) fn write_entry_value(request: WriteRequest) -> Vec<u8> {
    LogEntryValue {
        value: WriteRequests {
            writes: vec![request],
            ..WriteRequests::default()
        }
        .into(),
        ..LogEntryValue::default()
    }
    .encode_to_vec()
}

/// Flushes the leader's database before the log trims the entries it applied.
/// The database is held weakly: the shard closes it after the log.
pub(super) fn db_flush<F: Fs + 'static>(db: Weak<Db<F>>) -> FlushDatabase {
    Rc::new(move || {
        let db = Weak::clone(&db);
        Box::pin(async move {
            match db.upgrade() {
                Some(db) => db.flush().await.map_err(io::Error::other),
                // The shard closed it, after the log
                None => Ok(()),
            }
        })
    })
}

#[cfg(test)]
#[path = "../../../test/controller/lead/leader_controller/log.rs"]
mod tests;
