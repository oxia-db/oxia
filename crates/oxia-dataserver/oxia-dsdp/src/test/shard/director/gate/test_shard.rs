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

//! A shard of a director, for the tests: the calls to it, and what is behind its gate.

use std::fmt;
use std::path::Path;
use std::rc::Rc;

use buffa::{Message, MessageView};
use fanwal::Log;
use oxia_db::kvstore::GetBuf;
use oxia_db::{Checkpoint, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetRequestView, GetResponse, GetSequenceUpdatesRequestView, ListRequestView,
    NotificationsRequestView, RangeScanRequestView, ReadRequestView, Status, WriteRequest,
    WriteResponse,
};
use oxia_proto::replication::Feature;
use oxia_rt::Runtime;
use roble::Fs;

use crate::error::ShardError;
use crate::rpc::ReplicationRpc;
use crate::shard::director::ShardDirector;
use crate::shard::director::gate::{Gate, Place};
use crate::shard::lead::quorum::Quorum;
use crate::shard::lead::session_manager::Sessions;
use crate::shard::term::{
    FencedHead, Leadership, NewFollower, Role, ShardStatus, SplitRange, TermConfig,
};
use crate::shard::{Reader, Shard, ShardRole, Storage};
use crate::sm::StateMachine;
use crate::stream::{Replies, Requests};
use crate::wal::INVALID_OFFSET;

/// A shard of a director, which the tests call without naming it each time.
pub struct TestShard<F: Fs + 'static, R: ReplicationRpc + 'static> {
    director: Rc<ShardDirector<F, R>>,
    id: i64,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> fmt::Debug for TestShard<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("TestShard").field(&self.id).finish()
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> TestShard<F, R> {
    /// The shard `id` of `director`, whether the director runs it or not.
    pub fn of(director: &Rc<ShardDirector<F, R>>, id: i64) -> Rc<Self> {
        Rc::new(TestShard {
            director: Rc::clone(director),
            id,
        })
    }

    /// The shard `id`, which `director` runs from now on.
    pub fn create(director: &Rc<ShardDirector<F, R>>, id: i64) -> Rc<Self> {
        director.create(id).unwrap();
        Self::of(director, id)
    }

    pub fn shard(&self) -> i64 {
        self.id
    }

    pub fn director(&self) -> &Rc<ShardDirector<F, R>> {
        &self.director
    }
}

/// The calls that change the shard, and those that it serves in any role.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> TestShard<F, R> {
    pub async fn open(
        &self,
        namespace: &str,
        key_sorting: Option<Encoder>,
    ) -> Result<i64, ShardError> {
        self.director.open(namespace, self.id, key_sorting).await
    }

    pub async fn new_term(
        &self,
        namespace: &str,
        term: i64,
        config: Option<&TermConfig>,
    ) -> Result<FencedHead, ShardError> {
        let fenced = self.director.new_term(namespace, self.id, term, config);
        fenced.await
    }

    pub async fn become_leader(
        &self,
        namespace: &str,
        leadership: &Leadership,
        cancelled: impl Future<Output = ()>,
    ) -> Result<(), ShardError> {
        let director = &self.director;
        let led = director.become_leader(namespace, self.id, leadership, cancelled);
        led.await
    }

    pub async fn truncate(
        &self,
        namespace: &str,
        term: i64,
        head_offset: i64,
    ) -> Result<i64, ShardError> {
        let director = &self.director;
        let truncated = director.truncate(namespace, self.id, term, head_offset);
        truncated.await
    }

    pub async fn append_entries(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let director = &self.director;
        let ended = director.append_entries(namespace, self.id, term, split, requests, replies);
        ended.await
    }

    pub async fn install_snapshot(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let director = &self.director;
        let installed =
            director.install_snapshot(namespace, self.id, term, split, requests, replies);
        installed.await
    }

    pub async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError> {
        self.director.delete(namespace, self.id, term).await
    }

    /// Closes the shard alone, as the director closes all of its own.
    pub async fn close(&self) -> Result<(), ShardError> {
        match self.gate() {
            Some(gate) => gate.close().await,
            None => Ok(()),
        }
    }

    pub async fn add_follower(&self, new_follower: &NewFollower) -> Result<(), ShardError> {
        self.director.add_follower(self.id, new_follower).await
    }

    pub async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        let director = &self.director;
        let removed = director.remove_observer(self.id, term, follower, target_shard);
        removed.await
    }

    pub async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        self.director.freeze(self.id, term, frozen).await
    }

    pub async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        self.director.get_status(self.id).await
    }

    pub async fn commit_offset(&self) -> Result<i64, ShardError> {
        self.director.commit_offset(self.id).await
    }

    pub async fn checkpoint(&self) -> Result<Checkpoint<F>, ShardError> {
        self.director.checkpoint(self.id).await
    }

    pub async fn with_database<T>(
        &self,
        generation: u64,
        f: impl AsyncFnOnce(&Path) -> T,
    ) -> Result<T, ShardError> {
        self.director.with_database(self.id, generation, f).await
    }

    pub async fn record_checksum(&self) {
        self.gate()
            .expect("the core runs it")
            .record_checksum()
            .await;
    }
}

/// The calls of the clients. What a client reads goes to `on_next`, which ends the read as it
/// fails.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> TestShard<F, R> {
    pub async fn reader(&self) -> Result<Reader<F>, ShardError> {
        self.director.reader(self.id).await
    }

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
        let mut keys = self.reader().await?.list(request).await?;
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
        let mut records = self.reader().await?.range_scan(request).await?;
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
        let mut waiter = reader.sequence_updates(request.key).await?;
        let updates = async {
            let mut key = Vec::new();
            while waiter.receive(&mut key).await {
                on_next(&key).await?;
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

    pub async fn propose_write(
        &self,
        request: WriteRequest,
    ) -> Result<impl Future<Output = Result<WriteResponse, ShardError>> + use<F, R>, ShardError>
    {
        self.director.propose_write(self.id, request).await
    }

    pub async fn create_session(
        &self,
        timeout_ms: u32,
        identity: &[u8],
    ) -> Result<i64, ShardError> {
        let director = &self.director;
        let created = director.create_session(self.id, timeout_ms, identity);
        created.await
    }

    pub async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        self.director.keep_alive(self.id, session_id).await
    }

    pub async fn close_session(&self, session_id: i64) -> Result<(), ShardError> {
        self.director.close_session(self.id, session_id).await
    }
}

/// What is behind the gate. None of these waits for it: a shard that changes, or that no call
/// opened, looks like one that is no member.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> TestShard<F, R> {
    fn gate(&self) -> Option<Rc<Gate<F, R>>> {
        self.director.gate(self.id, ShardError::NotMember).ok()
    }

    pub(in crate::shard) fn peek<T>(&self, look: impl FnOnce(&Shard<F, R>) -> T) -> Option<T> {
        let gate = self.gate()?;
        let place = gate.place.try_read().ok()?;
        match &*place {
            Place::Open(shard) => Some(look(shard)),
            Place::Unopened | Place::Closed => None,
        }
    }

    pub fn runtime(&self) -> &Runtime {
        &self.director.shared.runtime
    }

    pub fn role(&self) -> Role {
        self.peek(ShardRole::role).unwrap_or(Role::NotMember)
    }

    pub fn is_open(&self) -> bool {
        self.peek(|_| ()).is_some()
    }

    pub fn term(&self) -> i64 {
        self.storage().map_or(INVALID_TERM, |storage| storage.term)
    }

    pub(crate) fn storage(&self) -> Option<Storage<F, R>> {
        self.peek(|shard| shard.storage().clone())
    }

    /// The database, which the shard then waits for as it closes it.
    pub(crate) fn db(&self) -> Option<StateMachine<F>> {
        self.storage().map(|storage| storage.sm)
    }

    pub(crate) fn wal(&self) -> Log {
        self.storage().expect("the shard is open").log
    }

    /// The offset of the last entry applied.
    pub fn applied_offset(&self) -> i64 {
        let storage = self.storage();
        storage.map_or(INVALID_OFFSET, |storage| storage.watches.applied_offset())
    }

    pub fn has_feature(&self, feature: Feature) -> bool {
        self.db().is_some_and(|db| db.features().contains(feature))
    }

    /// The quorum of the term that the shard leads.
    pub(in crate::shard) fn quorum(&self) -> Rc<Quorum<F, R>> {
        let quorum = self.peek(|shard| shard.leader().map(|leader| Rc::clone(leader.quorum())));
        quorum.expect("the shard is open").expect("the shard leads")
    }

    /// The sessions of the term that the shard leads.
    pub(crate) fn leading_sessions(&self) -> Rc<Sessions> {
        let sessions = self.peek(|shard| shard.leader().map(|leader| Rc::clone(leader.sessions())));
        sessions
            .expect("the shard is open")
            .expect("the shard leads")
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
        let bytes = request.encode_to_vec();
        let view = GetRequestView::decode_view(&bytes).unwrap();
        let mut response = GetResponse::default();
        let db = self.db().unwrap();
        let got = db.get(&view, &mut GetBuf::new(), &mut response).await;
        got.unwrap();
        (response.status == Status::OK).then(|| response.value.unwrap_or_default())
    }
}
