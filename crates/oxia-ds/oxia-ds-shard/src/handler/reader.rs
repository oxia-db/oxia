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

//! The reads of the clients of a shard: its [`ShardReader`].

use oxia_proto::io::oxia::proto::v1::{ListRequestView, RangeScanRequestView, ReadRequestView};
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::{Gets, Keys, Notifications, Records, SequenceUpdates, Shard, ShardReader};

/// They go to the state that the shard has now, and go on with it while the shard changes.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReader<F> for Shard<F, R> {
    async fn read<'request>(
        &self,
        request: &'request ReadRequestView<'request>,
    ) -> Result<Gets<'request, F>, ShardError> {
        self.current()?.read(request).await
    }

    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<F>, ShardError> {
        self.current()?.list(request).await
    }

    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<F>, ShardError> {
        self.current()?.range_scan(request).await
    }

    async fn sequence_updates(&self, key: &[u8]) -> Result<SequenceUpdates, ShardError> {
        self.current()?.sequence_updates(key).await
    }

    async fn notifications(&self, after: Option<i64>) -> Result<Notifications<F>, ShardError> {
        self.current()?.notifications(after).await
    }
}
