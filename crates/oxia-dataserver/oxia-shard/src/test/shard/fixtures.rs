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

//! What the tests ask a shard, and the writes of a client.

use fanwal::Log as Wal;
use oxia_db::{DatabaseReader, DbReader, INVALID_OFFSET, INVALID_TERM};
use oxia_proto::io::oxia::proto::v1::{GetRequest, Status, WriteRequest, WriteResponse};
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::error::ShardError;
use crate::log::LogReader;
use crate::rpc::ReplicationRpc;
use crate::shard::{ShardHandle, ShardRole, ShardState};
use crate::{Role, ShardWriter};

/// What a client reads goes to `on_next`, which ends the read as it fails.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    /// Writes `request`, and waits for its answer.
    pub async fn write_and_wait(&self, request: WriteRequest) -> Result<WriteResponse, ShardError> {
        self.write(request).await?.await
    }
}

/// What the tests ask a shard, which it answers between two changes. One that no call opened, or
/// that is closed, looks like one that is no member.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    pub(crate) async fn ask<T: 'static>(
        &self,
        look: impl FnOnce(&ShardState<F, R>) -> T + 'static,
    ) -> Option<T> {
        self.look(look).await.ok()
    }

    pub async fn role(&self) -> Role {
        self.ask(ShardRole::role).await.unwrap_or(Role::NotMember)
    }

    pub async fn term(&self) -> i64 {
        let term = self.ask(|state| state.replica().term().number);
        term.await.unwrap_or(INVALID_TERM)
    }

    /// A reader of the database, which the shard then waits for as it closes it.
    pub(crate) async fn db(&self) -> Option<DbReader<F>> {
        self.ask(|state| state.replica().reader().clone()).await
    }

    pub(crate) async fn log(&self) -> LogReader {
        let log = self.ask(|state| state.replica().log().clone());
        log.await.expect("the shard is open")
    }

    /// fanwal's own handle on the log.
    pub(crate) async fn wal(&self) -> Wal {
        self.log().await.wal().clone()
    }

    /// The offset of the last entry applied.
    pub async fn applied_offset(&self) -> i64 {
        let applied = self.ask(|state| state.replica().log().applied_offset());
        applied.await.unwrap_or(INVALID_OFFSET)
    }

    pub async fn has_feature(&self, feature: Feature) -> bool {
        let db = self.db().await;
        db.is_some_and(|db| db.features().contains(feature))
    }

    /// Closes the log under the shard: its writes then fail, and its close.
    pub async fn close_log(&self) {
        self.wal().await.close().await.unwrap();
    }

    /// The value of the record at `key`, or `None` if there is none.
    pub async fn value_of(&self, key: &[u8]) -> Option<Vec<u8>> {
        let request = GetRequest {
            key: key.to_vec(),
            include_value: true,
            ..GetRequest::default()
        };
        let db = self.db().await.unwrap();
        let response = oxia_db::tests::get(&db, &request).await.unwrap();
        (response.status == Status::OK).then(|| response.value.unwrap_or_default())
    }
}
