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

//! A member that a leader sends the entries to.

use oxia_async::{CancellationToken, Tasks};
use oxia_metrics::SyncGauge;
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_rpc::headers::{
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
};
use roble::Fs;

use super::sending::Sending;
use crate::leader::quorum::Voter;
use crate::replica::Replica;
use crate::rpc::ReplicateStreamProvider;

/// What a leader sends the entries for.
#[derive(Debug)]
pub(in crate::leader::quorum) enum Target {
    /// A follower of the shard.
    Follower {
        /// Whether it gets the advances of the commit offset once it has every
        /// entry, as the term pins `FEATURE_COMMIT_ADVERTISEMENT`.
        advertise_commit: bool,
        /// Whether it holds entries that only a snapshot takes away: it gets one before
        /// any entry, though the log has them all.
        needs_snapshot: bool,
    },
    /// A member of another shard that observes this one, such as a split child. It
    /// always gets the advances of the commit offset. One that holds no entry is seeded
    /// with a snapshot that holds one.
    Observer {
        /// The shard that it observes for.
        shard: i64,
        /// The headers of the streams to the member of a split child.
        split_metadata: Vec<(&'static str, String)>,
    },
}

impl Target {
    pub(super) fn is_observer(&self) -> bool {
        matches!(self, Target::Observer { .. })
    }

    pub(super) fn advertises_commit(&self) -> bool {
        match self {
            Target::Follower {
                advertise_commit, ..
            } => *advertise_commit,
            Target::Observer { .. } => true,
        }
    }

    /// Whether the member gets a snapshot, whatever the log has.
    pub(super) fn needs_snapshot(&self) -> bool {
        match self {
            Target::Follower { needs_snapshot, .. } => *needs_snapshot,
            Target::Observer { .. } => false,
        }
    }
}

/// Leader → another member: sends it the durable entries of the log after its last
/// ack, a stream after another until it closes. A member that needs entries that the
/// log trimmed gets a snapshot first.
///
/// Closed, it cancels the stream, and removes the files of a snapshot that it sends.
#[derive(Debug)]
pub(in crate::leader::quorum) struct Downstream {
    tasks: Tasks,
}

impl Downstream {
    /// Ends the stream, and waits until the files of a snapshot that it sends are gone.
    pub(in crate::leader::quorum) async fn close(self) {
        self.tasks.close().await;
    }
}

/// A [`Downstream`] that sends nothing yet: a follower first gets its slot in the votes.
pub(in crate::leader::quorum) struct Joining<F: Fs, R> {
    tasks: Tasks,
    sending: Sending<F, R>,
}

impl<F: Fs + 'static, R: ReplicateStreamProvider + 'static> Joining<F, R> {
    /// To send the entries of the log of `replica`, the leader's, to `member`, which holds those up
    /// to `ack_offset`. Its acks will be reported to `ack_offset_gauge`.
    pub(in crate::leader::quorum) fn new(
        ctx: CancellationToken,
        replica: &Replica<F, R>,
        member: String,
        target: Target,
        ack_offset: i64,
        ack_offset_gauge: SyncGauge,
    ) -> Self {
        let tasks = Tasks::new(replica.env().config.runtime.clone(), ctx);
        let ctx = tasks.ctx().clone();
        let sending = Sending::new(ctx, replica, member, target, ack_offset, ack_offset_gauge);
        Joining { tasks, sending }
    }

    /// The last entry that the member holds.
    pub(in crate::leader::quorum) fn ack_offset(&self) -> i64 {
        self.sending.ack_offset()
    }

    /// Starts to send. The acks go to `voter`, unless there is none: those of an observer are no
    /// votes.
    pub(in crate::leader::quorum) fn start(self, voter: Option<Voter>) -> Downstream {
        let Joining { tasks, mut sending } = self;
        sending.join(voter);
        tasks.spawn(sending.run());
        Downstream { tasks }
    }
}

/// The headers of the streams of a split observer, as Go's `withSplitMetadata`:
/// the hash range of the child, and the one of the parent if known. None for
/// any other observer.
pub(in crate::leader::quorum) fn split_metadata(
    split_hash_range: Option<&Int32HashRange>,
    split_parent_hash_range: Option<&Int32HashRange>,
) -> Vec<(&'static str, String)> {
    let Some(range) = split_hash_range else {
        return Vec::new();
    };
    let mut metadata = vec![
        (
            METADATA_SPLIT_HASH_RANGE_MIN,
            range.min_hash_inclusive.to_string(),
        ),
        (
            METADATA_SPLIT_HASH_RANGE_MAX,
            range.max_hash_inclusive.to_string(),
        ),
    ];
    if let Some(parent) = split_parent_hash_range {
        metadata.push((
            METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
            parent.min_hash_inclusive.to_string(),
        ));
        metadata.push((
            METADATA_SPLIT_PARENT_HASH_RANGE_MAX,
            parent.max_hash_inclusive.to_string(),
        ));
    }
    metadata
}

#[cfg(test)]
#[path = "../../../test/leader/quorum/downstream/downstream.rs"]
mod tests;
