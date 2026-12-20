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

//! The followers of the term, and the truncation of their logs.

use std::rc::Rc;

use buffa::EnumValue;
use oxia_common::feature;
use oxia_proto::replication::{
    AddFollowerRequestView, EntryId, Feature, ServingStatus, TruncateRequest,
};
use roble::Fs;

use super::error::LeaderError;
use super::leader_controller::LeaderController;
use super::log::{entry_id_of, get_highest_entry_of_term, invalid_entry_id};
use crate::controller::lead::follower_cursor::FollowerCursor;
use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use crate::db::INVALID_TERM;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::wal::INVALID_OFFSET;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Attaches a follower to the shard that leads its term, as Go's
    /// `AddFollower`: once it truncates the follower's log where it diverges
    /// from its own, a cursor sends the follower the entries it misses. A
    /// follower already attached is left as it is.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::InvalidTerm`]: the term isn't the shard's, or the
    ///   follower's head entry has a later term than the leader's.
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - [`LeaderError::FollowerMissingFeatures`]: the follower doesn't
    ///   support the features that the shard requires.
    /// - [`LeaderError::AllFollowersAttached`]: the replication factor has no
    ///   room for another follower.
    /// - [`LeaderError::FollowerAhead`]: the follower committed entries that
    ///   the leader doesn't have.
    /// - [`LeaderError::Rpc`]: the truncation of the follower failed.
    /// - Those of the log.
    pub async fn add_follower(
        &self,
        request: &AddFollowerRequestView<'_>,
    ) -> Result<(), LeaderError> {
        let _role = self.role.write().await;
        let follower = String::from_utf8_lossy(request.follower_name);
        let tracker = {
            let state = self.state.borrow();
            if request.term != state.term {
                return Err(LeaderError::InvalidTerm {
                    term: request.term,
                    current: state.term,
                });
            }
            let Some(leading) = state
                .leading
                .as_ref()
                .filter(|_| state.status == ServingStatus::LEADER)
            else {
                return Err(LeaderError::NotLeader);
            };
            if let Some(features) = request.follower_features.as_option() {
                let mut required: Vec<_> = state.term_options.features.clone();
                required.extend(self.db()?.features().iter().map(EnumValue::from));
                required.sort_by_key(EnumValue::to_i32);
                required.dedup();
                let missing = feature::missing(required, &features.supported);
                if !missing.is_empty() {
                    tracing::warn!(
                        namespace = self.namespace,
                        shard = self.shard,
                        %follower,
                        term = request.term,
                        ?missing,
                        "Rejecting follower: it does not support features required by the shard"
                    );
                    return Err(LeaderError::FollowerMissingFeatures {
                        follower: follower.into_owned(),
                        features: missing,
                    });
                }
            }
            let tracker = Rc::clone(&leading.tracker);
            if !request.observer {
                if state.followers.contains_key(&*follower) {
                    return Ok(());
                }
                if state.followers.len() == state.replication_factor as usize - 1 {
                    return Err(LeaderError::AllFollowersAttached);
                }
            }
            tracker
        };
        if request.observer {
            return self
                .add_observer_follower(request, &follower, &tracker)
                .await;
        }
        let head = entry_id_of(request.follower_head_entry_id.as_option());
        self.add_follower_cursor(&tracker, &follower, head, request.follower_commit_offset)
            .await
    }

    /// Attaches the cursor of `follower`, whose log ends at `head`, once it
    /// is truncated where it diverges from the leader's, as Go's
    /// `addFollower`.
    pub(super) async fn add_follower_cursor(
        &self,
        tracker: &Rc<QuorumAckTracker>,
        follower: &str,
        head: EntryId,
        commit_offset: Option<i64>,
    ) -> Result<(), LeaderError> {
        let (term, advertise_commit) = {
            let state = self.state.borrow();
            let advertise = state
                .term_options
                .features
                .iter()
                .any(|f| f.as_known() == Some(Feature::FEATURE_COMMIT_ADVERTISEMENT));
            (state.term, advertise)
        };
        let head = self
            .truncate_follower_if_needed(tracker, follower, self.shard, &head, commit_offset)
            .await
            .inspect_err(|error| {
                tracing::warn!(
                    namespace = self.namespace,
                    shard = self.shard,
                    follower,
                    follower_head_term = head.term,
                    follower_head_offset = head.offset,
                    term,
                    %error,
                    "Failed to truncate follower"
                );
            })?;
        let cursor = FollowerCursor::new(
            &self.runtime,
            follower,
            term,
            &self.namespace,
            self.shard,
            Rc::clone(&self.rpc),
            tracker,
            Rc::clone(&self.wal),
            self.db()?,
            head.offset,
            advertise_commit,
        )
        .inspect_err(|error| {
            tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                follower,
                term,
                %error,
                "Failed to create follower cursor"
            );
        })?;
        let mut state = self.state.borrow_mut();
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            leader_election_head_term = state.leader_election_head_entry_id.term,
            leader_election_head_offset = state.leader_election_head_entry_id.offset,
            follower,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            head_offset = self.wal.last_offset(),
            "Added follower"
        );
        cursor.report_ack_offset(
            self.ack_offset_gauge("oxia_server_follower_ack_offset_count", follower.to_owned()),
        );
        state.followers.insert(follower.to_owned(), cursor);
        Ok(())
    }

    /// The head of `follower`'s log once it is truncated where it diverges
    /// from the leader's, as Go's `truncateFollowerIfNeeded`: the invalid
    /// entry id when the follower can only get a snapshot.
    pub(super) async fn truncate_follower_if_needed(
        &self,
        tracker: &QuorumAckTracker,
        follower: &str,
        shard: i64,
        head: &EntryId,
        commit_offset: Option<i64>,
    ) -> Result<EntryId, LeaderError> {
        let (term, leader_head) = {
            let state = self.state.borrow();
            (state.term, state.leader_election_head_entry_id.clone())
        };
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            follower,
            leader_head_term = leader_head.term,
            leader_head_offset = leader_head.offset,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            follower_commit_offset = ?commit_offset,
            "Needs truncation?"
        );
        if let Some(commit_offset) = commit_offset
            && commit_offset > tracker.head_offset()
        {
            return Err(LeaderError::FollowerAhead {
                follower_commit_offset: commit_offset,
                leader_head_offset: tracker.head_offset(),
            });
        }
        if head.term == INVALID_TERM {
            if self.can_stream_after(tracker, head.offset) {
                return Ok(head.clone());
            }
            return Ok(invalid_entry_id());
        }
        if leader_head.term == INVALID_TERM && head.offset <= tracker.commit_offset() {
            return Ok(invalid_entry_id());
        }
        if head.term == leader_head.term && head.offset <= leader_head.offset {
            return Ok(head.clone());
        }
        if head.term > leader_head.term {
            return Err(LeaderError::InvalidTerm {
                term: head.term,
                current: leader_head.term,
            });
        }
        let mut last_entry_in_follower_term =
            get_highest_entry_of_term(&self.wal, head.term).await?;
        if head.term == last_entry_in_follower_term.term
            && head.offset <= last_entry_in_follower_term.offset
        {
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                follower,
                "No need to truncate follower"
            );
            return Ok(head.clone());
        }
        if let Some(commit_offset) = commit_offset {
            let follower_committed_offset = commit_offset.min(head.offset);
            if follower_committed_offset > last_entry_in_follower_term.offset {
                let wal_first_offset = self.wal.first_offset();
                if follower_committed_offset + 1 < wal_first_offset {
                    tracing::info!(
                        namespace = self.namespace,
                        shard = self.shard,
                        term,
                        follower,
                        commit_offset,
                        wal_first_offset,
                        "Follower is behind the wal of the leader, sending a snapshot"
                    );
                    return Ok(invalid_entry_id());
                }
                if head.offset == follower_committed_offset {
                    return Ok(head.clone());
                }
                last_entry_in_follower_term = EntryId {
                    term: INVALID_TERM,
                    offset: follower_committed_offset,
                    ..EntryId::default()
                };
            }
        } else if last_entry_in_follower_term.offset == INVALID_OFFSET
            && self.wal.first_offset() != 0
            && tracker.commit_offset() != INVALID_OFFSET
        {
            tracing::info!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                follower,
                wal_first_offset = self.wal.first_offset(),
                "Follower is behind the wal of the leader, sending a snapshot"
            );
            return Ok(invalid_entry_id());
        }
        let request = TruncateRequest {
            namespace: self.namespace.as_bytes().to_vec(),
            shard,
            term,
            head_entry_id: last_entry_in_follower_term.into(),
            ..TruncateRequest::default()
        };
        let response = self.rpc.truncate(follower, &request).await?;
        let head = (*response.head_entry_id).clone();
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            follower,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            "Truncated follower"
        );
        Ok(head)
    }

    /// Whether the leader can bring up to date, with the entries of its log,
    /// a follower whose database holds the committed entries up to `offset`,
    /// and that has no other entry, as Go's `canStreamAfter`.
    fn can_stream_after(&self, tracker: &QuorumAckTracker, offset: i64) -> bool {
        let commit_offset = tracker.commit_offset();
        if offset == INVALID_OFFSET || offset > commit_offset {
            return false;
        }
        let wal_first_offset = self.wal.first_offset();
        if wal_first_offset == INVALID_OFFSET {
            return offset == commit_offset;
        }
        offset + 1 >= wal_first_offset
    }
}
