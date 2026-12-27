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

//! The calls of the coordinator to a shard.

use std::rc::Rc;

use oxia_db::INVALID_TERM;
use roble::Fs;

use crate::error::ShardError;
use crate::message::ShardMessage;
use crate::provider::ReplicationProvider;
use crate::{
    FencedHead, Leadership, LocalShard, NewFollower, NewTermConfig, ShardControl, ShardStatus,
};

/// They are messages to the event loop, but for the status, which doesn't wait for the changes.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for LocalShard<F, R> {
    async fn new_term(
        &self,
        namespace: &str,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        self.tell("NewTerm", term.unwrap_or(INVALID_TERM), |answer| {
            ShardMessage::NewTerm {
                namespace: namespace.to_owned(),
                term,
                config,
                answer,
            }
        })
        .await
    }

    async fn become_leader(
        &self,
        namespace: &str,
        leadership: Leadership,
    ) -> Result<(), ShardError> {
        self.tell("BecomeLeader", leadership.term, |answer| {
            ShardMessage::BecomeLeader {
                namespace: namespace.to_owned(),
                leadership,
                answer,
            }
        })
        .await
    }

    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        self.tell("AddFollower", new_follower.term, |answer| {
            ShardMessage::AddFollower {
                new_follower,
                answer,
            }
        })
        .await
    }

    async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        self.tell("RemoveObserver", term, |answer| {
            ShardMessage::RemoveObserver {
                term,
                follower: follower.to_owned(),
                target_shard,
                answer,
            }
        })
        .await
    }

    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        self.tell("FreezeShard", term, |answer| ShardMessage::Freeze {
            term,
            frozen,
            answer,
        })
        .await
    }

    /// As Go's follower, it doesn't wait for a change. A coordinator that takes over gives a member
    /// 3 s to say that it is in its place, and elects a leader otherwise, for which the shard would
    /// leave the install of a snapshot halfway.
    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        if self.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        let mut status = self.fields.published.status()?;
        if let Ok(replica) = self
            .fields
            .published
            .ask_leader(|leader| Rc::clone(&leader.replica))
        {
            status.stats = Some(replica.stats().await);
        }
        Ok(status)
    }

    async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError> {
        self.tell("DeleteShard", term, |answer| ShardMessage::Delete {
            namespace: namespace.to_owned(),
            term,
            answer,
        })
        .await
    }
}
