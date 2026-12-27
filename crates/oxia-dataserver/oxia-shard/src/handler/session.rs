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

//! The sessions of the clients of a shard: its [`ShardSession`].

use std::rc::Rc;

use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::{LocalShard, ShardSession};

/// The sessions of the clients are those of the term that the shard leads.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardSession for LocalShard<F, R> {
    async fn create_session(&self, timeout_ms: u32, identity: &[u8]) -> Result<i64, ShardError> {
        let sessions = Rc::clone(&self.writer()?.sessions);
        sessions.create_session(timeout_ms, identity).await
    }

    async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        self.leader()?.sessions.keep_alive(session_id)
    }

    async fn close_session(&self, session_id: i64) -> Result<(), ShardError> {
        let sessions = Rc::clone(&self.writer()?.sessions);
        sessions.close_session(session_id).await
    }
}
