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

//! The requests of the entries, each in a batch of its own.

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{WriteRequestView, WriteResponse};
use roble::Fs;

use super::Db;
use super::inner::{COMMIT_OFFSET_KEY, LAST_VERSION_ID_KEY};
use super::operations::Operations;
use super::records::put_number;
use crate::DbError;

impl<F: Fs> Db<F> {
    /// Applies the write request of the log entry at `offset`, in a batch of its own, and writes
    /// what it did to `response`.
    ///
    /// On an error, nothing is committed, and the response says nothing.
    pub(super) async fn process_write(
        &mut self,
        request: WriteRequestView<'_>,
        offset: i64,
        timestamp: u64,
        response: &mut WriteResponse,
    ) -> Result<(), DbError> {
        let applied = self.apply_write(request, offset, timestamp, response).await;
        if applied.is_err() {
            // What the operations before the failure did isn't committed: Go
            // returns no response
            response.clear();
        }
        applied
    }

    /// Applies the write of [`process_write`](Self::process_write). Unless it is done, `response`
    /// still says what the operations before the failure did.
    async fn apply_write(
        &mut self,
        request: WriteRequestView<'_>,
        offset: i64,
        timestamp: u64,
        response: &mut WriteResponse,
    ) -> Result<(), DbError> {
        let (inner, scratch) = (&*self.reader.inner, &mut self.scratch);
        let mut batch = inner.kv.write_batch();
        scratch.notifications.start(
            inner.notifications_tracker.enabled(),
            inner.shard,
            offset,
            timestamp,
        );
        let mut operations = Operations {
            batch: &mut batch,
            scratch,
            version_id: self.version_id,
            timestamp,
        };
        operations.apply(request, response).await?;
        let version_id = operations.version_id;
        let sizes = &mut scratch.sizes;
        put_number(&mut batch, sizes, COMMIT_OFFSET_KEY, offset, timestamp)?;
        put_number(
            &mut batch,
            sizes,
            LAST_VERSION_ID_KEY,
            version_id,
            timestamp,
        )?;
        scratch.notifications.write(&mut batch)?;
        batch.commit().await?;
        self.version_id = version_id;
        inner
            .notifications_tracker
            .committed(&scratch.notifications);
        Ok(())
    }

    /// Records the entry at `offset` as applied, with no effect: one that holds no write. Only the
    /// commit offset is written.
    pub(super) async fn record_applied(
        &mut self,
        offset: i64,
        timestamp: u64,
    ) -> Result<(), DbError> {
        let mut batch = self.reader.inner.kv.write_batch();
        let sizes = &mut self.scratch.sizes;
        put_number(&mut batch, sizes, COMMIT_OFFSET_KEY, offset, timestamp)?;
        batch.commit().await
    }
}
