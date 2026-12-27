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

//! The calls of the coordinator to a shard: its [`ShardControl`].

use oxia_async::promise;
use roble::Fs;

use crate::error::ShardError;
use crate::messages::ControlChange;
use crate::replication::ReplicationProvider;
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, Shard, ShardControl, ShardStatus};

/// They are changes, which the control loop makes, but for the status, which doesn't wait for the
/// changes. A loop that has ended, or that ends, drops them, and what they answer with: the shard is
/// closed then.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for Shard<F, R> {
    async fn new_term(
        &self,
        namespace: &str,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        let (answer, answered) = promise();
        let change = ControlChange::NewTerm {
            namespace: namespace.to_owned(),
            term,
            config,
            answer,
        };
        let _ = self.inner.control.send(Box::new(change));
        answered.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn become_leader(
        &self,
        namespace: &str,
        leadership: Leadership,
    ) -> Result<(), ShardError> {
        let (answer, answered) = promise();
        let change = ControlChange::BecomeLeader {
            namespace: namespace.to_owned(),
            leadership,
            answer,
        };
        let _ = self.inner.control.send(Box::new(change));
        answered.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        let (answer, answered) = promise();
        let change = ControlChange::AddFollower {
            new_follower,
            answer,
        };
        let _ = self.inner.control.send(Box::new(change));
        answered.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        let (answer, answered) = promise();
        let change = ControlChange::RemoveObserver {
            term,
            follower: follower.to_owned(),
            target_shard,
            answer,
        };
        let _ = self.inner.control.send(Box::new(change));
        answered.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        let (answer, answered) = promise();
        let change = ControlChange::Freeze {
            term,
            frozen,
            answer,
        };
        let _ = self.inner.control.send(Box::new(change));
        answered.await.unwrap_or(Err(ShardError::Closed))
    }

    /// As Go's follower, it doesn't wait for a change. A coordinator that takes over gives a member
    /// 3 s to say that it is in its place, and elects a leader otherwise, for which the shard would
    /// leave the install of a snapshot halfway.
    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        let mut status = self.status()?;
        if let Ok(leader) = self.leader() {
            status.stats = Some(leader.reader.stats().await);
        }
        Ok(status)
    }

    async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError> {
        let (answer, answered) = promise();
        let change = ControlChange::Delete {
            namespace: namespace.to_owned(),
            term,
            answer,
        };
        let _ = self.inner.control.send(Box::new(change));
        answered.await.unwrap_or(Err(ShardError::Closed))
    }
}
