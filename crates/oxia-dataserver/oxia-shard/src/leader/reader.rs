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

//! The reads of the clients from the replica of a leader.

use std::rc::Rc;

use oxia_db::{DatabaseReader, DbReader, EndOnClose, Gets, Keys, ReadInProgress, Records, Stats};
use oxia_proto::io::oxia::proto::v1::{ListRequestView, RangeScanRequestView, ReadRequestView};
use roble::Fs;

use crate::ShardReader;
use crate::error::ShardError;
use crate::replica::Replica;

/// The local replica of a leader, for those who read it: the clients, through their shard, and
/// the status of the shard. It keeps the database open, as each read of it does.
#[derive(Debug)]
pub(crate) struct ReplicaReader<F: Fs> {
    shard: i64,
    db: DbReader<F>,
}

impl<F: Fs> ReplicaReader<F> {
    /// Reads `replica`, in its term.
    pub(super) fn new<R>(replica: &Replica<F, R>) -> Self {
        ReplicaReader {
            shard: replica.env().shard,
            db: replica.reader().clone(),
        }
    }

    /// The statistics of the database.
    pub(crate) async fn stats(&self) -> Stats {
        self.db.stats().await
    }
}

impl<F: Fs + 'static> ShardReader for ReplicaReader<F> {
    type Fs = F;

    async fn read<'request>(
        &self,
        request: &'request ReadRequestView<'request>,
    ) -> Result<Gets<'request, F>, ShardError> {
        tracing::debug!(shard = self.shard, "Received read request");
        Ok(self.db.read(request))
    }

    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<F>, ShardError> {
        tracing::debug!(
            shard = self.shard,
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received list request"
        );
        Ok(self.db.list(request).await?)
    }

    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<F>, ShardError> {
        tracing::debug!(
            shard = self.shard,
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received range-scan request"
        );
        Ok(self.db.range_scan(request).await?)
    }

    fn end_on_close(&self, read: Rc<dyn ReadInProgress>) -> Result<EndOnClose, ShardError> {
        Ok(self.db.end_on_close(read))
    }
}
