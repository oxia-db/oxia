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

//! What the tests look at behind the lock of a shard, and the reads and the writes of a client.

use std::rc::Rc;

use fanwal::Log;
use oxia_db::{Database, Db, INVALID_OFFSET, INVALID_TERM};
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetResponse, GetSequenceUpdatesRequestView, ListRequestView,
    NotificationsRequestView, RangeScanRequestView, ReadRequestView, Status, WriteRequest,
    WriteResponse,
};
use oxia_proto::replication::Feature;
use oxia_rt::Runtime;
use roble::Fs;

use crate::Role;
use crate::error::ShardError;
use crate::leader::quorum::Quorum;
use crate::leader::session::Sessions;
use crate::replica::{Replica, ShardLog};
use crate::rpc::ReplicationRpc;
use crate::shard::{Shard, ShardRole, ShardState};

/// What a client reads goes to `on_next`, which ends the read as it fails.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> Shard<F, R> {
    pub async fn read(
        &self,
        request: &ReadRequestView<'_>,
        mut on_next: impl AsyncFnMut(&GetResponse) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let reader = self.reader().await?;
        let mut gets = reader.read(request);
        while let Some(response) = gets.next().await? {
            on_next(response).await?;
        }
        Ok(())
    }

    pub async fn list(
        &self,
        request: &ListRequestView<'_>,
        mut on_next: impl AsyncFnMut(&[u8]) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let reader = self.reader().await?;
        let mut keys = reader.list(request).await?;
        while let Some(key) = keys.next().await? {
            on_next(key).await?;
        }
        Ok(())
    }

    pub async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
        mut on_next: impl AsyncFnMut(&GetResponse) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let reader = self.reader().await?;
        let mut records = reader.range_scan(request).await?;
        while let Some(record) = records.next().await? {
            on_next(record).await?;
        }
        Ok(())
    }

    pub async fn get_sequence_updates(
        &self,
        request: &GetSequenceUpdatesRequestView<'_>,
        mut on_next: impl AsyncFnMut(&[u8]) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let reader = self.reader().await?;
        let mut last_keys = reader.sequence_updates(request.key).await?;
        let updates = async {
            while let Some(key) = last_keys.next().await {
                on_next(key).await?;
            }
            Ok(())
        };
        reader.until_ended(updates).await.unwrap_or(Ok(()))
    }

    pub async fn get_notifications(
        &self,
        request: &NotificationsRequestView<'_>,
        mut on_next: impl AsyncFnMut(i64, &[u8]) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let reader = self.reader().await?;
        let mut subscription = reader.subscribe(request.start_offset_exclusive)?;
        let notified = async {
            loop {
                for (offset, batch) in subscription.next().await?.iter() {
                    on_next(offset, batch).await?;
                }
            }
        };
        reader.until_ended(notified).await?
    }

    pub async fn write(&self, request: WriteRequest) -> Result<WriteResponse, ShardError> {
        self.propose_write(request).await?.await
    }
}

/// What is behind the lock. None of these waits for it: a shard that changes, or that no call
/// opened, looks like one that is no member.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> Shard<F, R> {
    pub(crate) fn peek<T>(&self, look: impl FnOnce(&ShardState<F, R>) -> T) -> Option<T> {
        let state = self.state.try_read().ok()?;
        state.as_ref().map(look)
    }

    pub fn runtime(&self) -> &Runtime {
        &self.config.runtime
    }

    pub fn role(&self) -> Role {
        self.peek(ShardRole::role).unwrap_or(Role::NotMember)
    }

    pub fn is_open(&self) -> bool {
        self.peek(|_| ()).is_some()
    }

    pub fn term(&self) -> i64 {
        let term = self.peek(|state| state.replica().term().number);
        term.unwrap_or(INVALID_TERM)
    }

    /// The database, which the shard then waits for as it closes it.
    pub(crate) fn db(&self) -> Option<Db<F>> {
        self.peek(|state| state.replica().db().clone())
    }

    pub(crate) fn log(&self) -> ShardLog {
        let log = self.peek(|state| state.replica().log().clone());
        log.expect("the shard is open")
    }

    /// fanwal's own handle on the log.
    pub(crate) fn wal(&self) -> Log {
        self.log().wal().clone()
    }

    /// The offset of the last entry applied.
    pub fn applied_offset(&self) -> i64 {
        let applied = self.peek(|state| state.replica().log().offsets().applied_offset());
        applied.unwrap_or(INVALID_OFFSET)
    }

    pub fn has_feature(&self, feature: Feature) -> bool {
        self.db().is_some_and(|db| db.features().contains(feature))
    }

    /// The quorum of the term that the shard leads.
    pub(crate) fn quorum(&self) -> Rc<Quorum<F, R>> {
        let quorum = self.peek(|state| state.leader().map(|leader| Rc::clone(leader.quorum())));
        quorum.expect("the shard is open").expect("the shard leads")
    }

    /// The sessions of the term that the shard leads.
    pub(crate) fn leading_sessions(&self) -> Rc<Sessions> {
        let sessions = self.peek(|state| state.leader().map(|leader| Rc::clone(leader.sessions())));
        sessions
            .expect("the shard is open")
            .expect("the shard leads")
    }

    /// Ends the role of the shard, as a change of it does, and takes its replica, which is then
    /// the test's to close.
    pub(crate) async fn stop_role(&self) -> Replica<F, R> {
        let state = self.state.write().await.take();
        state.expect("the shard is open").stop().await
    }

    pub(crate) async fn flush_db(&self) {
        self.db().unwrap().flush().await.unwrap();
    }

    /// Closes the log under the shard: its writes then fail, and its close.
    pub async fn close_log(&self) {
        self.wal().close().await.unwrap();
    }

    /// The value of the record at `key`, or `None` if there is none.
    pub async fn value_of(&self, key: &[u8]) -> Option<Vec<u8>> {
        let request = GetRequest {
            key: key.to_vec(),
            include_value: true,
            ..GetRequest::default()
        };
        let response = oxia_db::tests::get(&self.db().unwrap(), &request).await;
        let response = response.unwrap();
        (response.status == Status::OK).then(|| response.value.unwrap_or_default())
    }
}
