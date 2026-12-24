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

//! The observers of the term, such as the members of a split child.

use std::rc::Rc;

use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::EntryId;
use roble::Fs;

use super::leader_controller::LeaderController;
use crate::controller::lead::follower_cursor::FollowerCursor;
use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use crate::controller::term::{NewFollower, Observer};
use crate::error::{LeaderError, WalError};
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::wal::ShardLog;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Attaches an observer, as Go's `addObserverFollower`: the member of the
    /// shard of the observer's target, such as a split child, or of this shard
    /// without one. A node can observe for several shards, each with a cursor.
    /// An observer already attached is left as it is.
    pub(super) async fn add_observer_follower(
        &self,
        observer: &Observer,
        new_follower: &NewFollower,
        tracker: &Rc<QuorumAckTracker>,
    ) -> Result<(), LeaderError> {
        if observer.split_hash_range.is_some() && self.db()?.deferred_split_filter().is_some() {
            return Err(LeaderError::SplitFilterPending);
        }
        let follower = &new_follower.head.name;
        let target_shard = observer.target_shard.unwrap_or(self.shard);
        let observer_key = format!("{follower}:{target_shard}");
        if self.state.borrow().observers.contains_key(&observer_key) {
            return Ok(());
        }
        self.add_observer(
            tracker,
            observer_key,
            follower,
            new_follower.head.head_entry_id.clone(),
            target_shard,
            observer.split_hash_range.as_ref(),
            observer.split_parent_hash_range.as_ref(),
        )
        .await
    }

    /// Attaches the cursor of the observer `follower` of `target_shard`, whose
    /// log ends at `head`, once it is truncated where it diverges from the
    /// leader's, as Go's `addObserver`. The cursor streams in the leader's
    /// term, which the coordinator fences the child with.
    #[allow(clippy::too_many_arguments)]
    async fn add_observer(
        &self,
        tracker: &Rc<QuorumAckTracker>,
        observer_key: String,
        follower: &str,
        head: EntryId,
        target_shard: i64,
        split_hash_range: Option<&Int32HashRange>,
        split_parent_hash_range: Option<&Int32HashRange>,
    ) -> Result<(), LeaderError> {
        let term = self.term();
        // The commit offset of an observer is of the shard it observes for,
        // not of the leader's
        let head = self
            .truncate_follower_if_needed(tracker, follower, target_shard, &head, None)
            .await
            .inspect_err(|error| {
                tracing::error!(
                    namespace = self.namespace,
                    shard = self.shard,
                    follower,
                    follower_head_term = head.term,
                    follower_head_offset = head.offset,
                    term,
                    %error,
                    "Failed to truncate observer follower"
                );
            })?;
        let cursor = FollowerCursor::new_observer(
            &self.runtime,
            follower,
            term,
            &self.namespace,
            target_shard,
            Rc::clone(&self.rpc),
            tracker,
            self.wal
                .cursor(self.wal.first_offset())
                .map_err(WalError::from)?,
            self.db()?,
            head.offset,
            split_hash_range,
            split_parent_hash_range,
        );
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            follower,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            head_offset = self.wal.last_offset(),
            term,
            "Added observer follower"
        );
        cursor.report_ack_offset(self.ack_offset_gauge(
            "oxia_server_observer_ack_offset_count",
            observer_key.clone(),
        ));
        self.state
            .borrow_mut()
            .observers
            .insert(observer_key, cursor);
        Ok(())
    }

    /// Detaches the observer `follower` of `target_shard` in `term`, as Go's
    /// `RemoveObserver`: its cursor closes. One not attached is left as it is.
    ///
    /// # Errors
    ///
    /// [`LeaderError::InvalidTerm`]: the term isn't the shard's.
    pub async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), LeaderError> {
        let _role = self.role.write().await;
        let current = self.term();
        if term != current {
            return Err(LeaderError::InvalidTerm { term, current });
        }
        let observer_key = format!("{follower}:{target_shard}");
        let observer = self.state.borrow_mut().observers.remove(&observer_key);
        let Some(observer) = observer else {
            return Ok(());
        };
        observer.close().await;
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            observer_key,
            term,
            "Removed observer follower"
        );
        Ok(())
    }
}
