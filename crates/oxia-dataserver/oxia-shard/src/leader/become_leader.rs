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

//! How a fenced shard becomes the leader of its term.

use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::CancellationToken;
use oxia_db::{DatabaseReader, feature};
use oxia_proto::proto::{ControlRequest, FeatureEnableRequest};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::Serving;
use super::leader::Leader;
use crate::ShardWriter;
use crate::error::ShardError;
use crate::files::Files;
use crate::leader::quorum::{FollowerHead, Proposal, Quorum};
use crate::replica::{Applying, Replica};
use crate::rpc::ReplicationRpc;
use crate::shard::Changed;

/// The term that a fenced shard leads, and its followers.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Leadership {
    /// The term, which must be the shard's.
    pub term: i64,
    /// How many members of the shard, the leader with them, hold each entry.
    pub replication_factor: u32,
    /// The followers that the leader attaches first, in this order.
    pub followers: Vec<FollowerHead>,
    /// The features that every member of the ensemble supports.
    pub features_supported: Vec<EnumValue<Feature>>,
}

/// Leads the shard of `files`, whose role ended, in its term, as Go's `BecomeLeader`: it
/// attaches the followers of `leadership`, commits the entries of the earlier terms, applies
/// those that its database doesn't hold, and serves the clients from then on. On a failure, the
/// shard is fenced again. It waits for the followers as long as `ctx` lasts, as Go's with the
/// context of its call.
///
/// # Errors
///
/// - Those of [`Quorum::add_follower`].
/// - [`ShardError::Cancelled`]: `ctx` was cancelled while the leader waited for its followers to
///   commit its entries.
/// - [`ShardError::Closed`]: the shard closed meanwhile.
/// - [`ShardError::MissingFeatures`]: the database enabled features that the ensemble
///   doesn't support.
/// - Those of the log, and of an entry that doesn't apply.
pub(crate) async fn become_leader<F: Fs + 'static, R: ReplicationRpc + 'static>(
    files: Files<F, R>,
    leadership: &Leadership,
    ctx: &CancellationToken,
) -> Changed<F, R, ()> {
    let head = match files.log.reader().last_entry_id().await {
        Ok(head) => head,
        Err(error) => return (Some(files.into()), Err(error)),
    };
    let Files { log, mut replica } = files;
    let env = Rc::clone(replica.env());
    let (quorum, answers, log) = Quorum::start(
        env.ctx.child_token(),
        &replica,
        log,
        head,
        leadership.replication_factor,
    );
    let mut applying = Applying::new(&replica).answering(answers);
    let caught_up = catch_up(&mut replica, &quorum, &mut applying, leadership, ctx);
    if let Err(error) = caught_up.await {
        let log = quorum.close(log).await;
        return (Some(Files { log, replica }.into()), Err(error));
    }
    let leader = Leader {
        replica: replica.start(env.ctx.child_token(), applying),
        quorum: Rc::new(quorum),
        log,
    };
    let enabled = leader.enable_features(&leadership.features_supported);
    if let Err(error) = enabled.await {
        return (Some(leader.close().await.into()), Err(error));
    }
    env.published.lead(Serving::new(&leader));
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        term = leader.replica.term().number,
        "Started leading the shard"
    );
    (Some(leader.into()), Ok(()))
}

/// Commits the log of `replica`, once the followers of `leadership` are attached, and applies it
/// with `applying`. The ensemble must then support the features that the database enabled.
async fn catch_up<F: Fs + 'static, R: ReplicationRpc + 'static>(
    replica: &mut Replica<F, R>,
    quorum: &Quorum<F, R>,
    applying: &mut Applying<F, R>,
    leadership: &Leadership,
    ctx: &CancellationToken,
) -> Result<(), ShardError> {
    for follower in &leadership.followers {
        quorum.add_follower(follower, replica, ctx).await?;
    }
    commit_log(replica, quorum, ctx).await?;
    let quorum_commit_offset = replica.log().quorum_commit_offset();
    replica.apply_up_to(applying, quorum_commit_offset).await?;
    check_features(replica, &leadership.features_supported)
}

/// Commits every entry of the log of `replica`. The votes for those of an earlier term don't: they
/// are committed with an entry of this term after them.
async fn commit_log<F: Fs + 'static, R: 'static>(
    replica: &Replica<F, R>,
    quorum: &Quorum<F, R>,
    ctx: &CancellationToken,
) -> Result<(), ShardError> {
    let (log, head_offset) = (replica.log(), replica.log().durable_offset());
    if head_offset <= log.applied_offset() {
        return Ok(());
    }
    let no_op = quorum.write(Proposal::NoOp).await?;
    let mut commit = log.subscribe_quorum_commit();
    tokio::select! {
        biased;
        () = commit.wait(head_offset + 1) => Ok(()),
        // Ahead of the no-op, which a shard that closes drops too
        () = ctx.cancelled() => Err(replica.env().interrupted()),
        // Nothing applies it yet: the log dropped it
        dropped = no_op => dropped.map(drop),
    }
}

/// Checks that the ensemble, which supports the features `supported`, supports those that
/// the database of `replica` enabled: a member without them would apply the entries
/// differently.
fn check_features<F: Fs + 'static, R>(
    replica: &Replica<F, R>,
    supported: &[EnumValue<Feature>],
) -> Result<(), ShardError> {
    let enabled = replica.reader().features();
    let features = feature::missing(enabled.iter().map(EnumValue::from), supported);
    if features.is_empty() {
        return Ok(());
    }
    let term = replica.term().number;
    tracing::warn!(
        namespace = replica.env().namespace,
        shard = replica.env().shard,
        term,
        missing = ?features,
        "Refusing to lead: the ensemble does not support features already enabled on the shard"
    );
    Err(ShardError::MissingFeatures { term, features })
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Leader<F, R> {
    /// Enables the features that the ensemble supports, ahead of every write of the term:
    /// its entries are applied with the same ones throughout.
    async fn enable_features(&self, supported: &[EnumValue<Feature>]) -> Result<(), ShardError> {
        let enabled = self.replica.reader().features();
        let disabled =
            |f: &EnumValue<_>| feature::supported(*f).is_some_and(|f| !enabled.contains(f));
        let features: Vec<_> = supported.iter().copied().filter(disabled).collect();
        if features.is_empty() {
            return Ok(());
        }
        let enable = FeatureEnableRequest {
            features,
            ..FeatureEnableRequest::default()
        };
        let request = ControlRequest {
            value: enable.into(),
            ..ControlRequest::default()
        };
        let enabled = self.quorum.write(Proposal::Control(request)).await?;
        self.quorum.durable(enabled).await
    }
}
