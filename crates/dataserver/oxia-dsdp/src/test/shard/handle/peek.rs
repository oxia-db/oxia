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

//! What the tests look at behind the gate of a shard.

use std::rc::Rc;

use buffa::{Message, MessageView};
use fanwal::Log;
use oxia_db::INVALID_TERM;
use oxia_db::kvstore::GetBuf;
use oxia_proto::io::oxia::proto::v1::{GetRequest, GetRequestView, GetResponse, Status};
use oxia_proto::replication::Feature;
use oxia_rt::Runtime;
use roble::Fs;

use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::handle::ShardHandle;
use crate::shard::handle::handle::Place;
use crate::shard::lead::session_manager::Sessions;
use crate::shard::quorum::Quorum;
use crate::shard::term::Role;
use crate::shard::{Shard, ShardRole, Storage};
use crate::sm::StateMachine;
use crate::wal::INVALID_OFFSET;

/// None of these waits for the gate: a shard that changes, or that no call opened, looks
/// like one that is no member.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    pub(in crate::shard) fn peek<T>(&self, look: impl FnOnce(&Shard<F, R>) -> T) -> Option<T> {
        match &*self.place.try_read().ok()? {
            Place::Open(shard) => Some(look(shard)),
            Place::Unopened | Place::Closed => None,
        }
    }

    pub fn runtime(&self) -> &Runtime {
        &self.shared.runtime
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
