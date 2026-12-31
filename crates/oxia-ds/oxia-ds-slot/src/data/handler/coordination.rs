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

//! `OxiaCoordination`, the service of the coordinator, on the internal port, from
//! `internal_rpc_server.go`: the calls that move a shard between terms and roles. Those for the whole
//! server are the ctl slot's ([routing](../../../../../../docs/rust/3-routing.md) §9): they never come
//! here, and would get `Unimplemented`.

use std::convert::Infallible;
use std::future::pending;
use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::server::{CallerGone, SlotContext};
use grpc_compio::{Request, Response, Status};
use oxia_async::CancellationToken;
use oxia_ds_shard::{
    FollowerHead, Leadership, NewFollower, NewTermConfig, Observer, Role, ShardControl,
    ShardDirector,
};
use oxia_proto::io::oxia::proto::v1::__buffa::view::Int32HashRangeView;
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::{
    AddFollowerRequest, AddFollowerResponse, BecomeLeaderRequest, BecomeLeaderResponse,
    DeleteShardRequest, DeleteShardResponse, EntryId, FreezeShardRequest, FreezeShardResponse,
    GetStatusRequest, GetStatusResponse, NewTermRequest, NewTermResponse, RemoveObserverRequest,
    RemoveObserverResponse, ServingStatus, ShardStats, TermFeatures,
};
use oxia_proto::services::RequestView;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordination;

use crate::ctl::{CTL_SLOT, Left};
use crate::{DataSlot, ToCtl};

/// The answer to a call: the encoding of its response, or the status that it ends with.
type Answer = Result<Response<Bytes>, Status>;

/// Cancels `ctx` once `caller` is gone, and never ends: a change that waits no longer than its caller runs beside it.
async fn cancel_with_caller(caller: Option<CallerGone>, ctx: &CancellationToken) -> Infallible {
    if let Some(caller) = caller {
        caller.gone().await;
        ctx.cancel();
    }
    pending().await
}

/// The service of the coordinator on a data slot.
///
/// The service is shielded: a call that has started goes on to its end if the coordinator gives up on it. But an
/// election stops waiting for the followers then, as Go's leader, which waits for them with the context of the call,
/// and a member that joins, or is removed, doesn't wait for its turn.
#[derive(Debug)]
pub(crate) struct CoordinationService<D: ShardDirector + 'static> {
    slot_ctx: SlotContext<DataSlot<D>>,
}

impl<D: ShardDirector + 'static> CoordinationService<D> {
    /// The service of the calls that the slot of `slot_ctx` runs.
    #[must_use]
    pub(crate) fn new(slot_ctx: SlotContext<DataSlot<D>>) -> Self {
        CoordinationService { slot_ctx }
    }
}

impl<D: ShardDirector + 'static> OxiaCoordination for CoordinationService<D> {
    /// The shard, which the server opens if no call did, takes the term.
    async fn new_term(&self, request: Request<RequestView<NewTermRequest>>) -> Answer {
        let request = request.get_ref().reborrow();
        let namespace = String::from_utf8_lossy(request.namespace);
        let (shard, term) = (request.shard, request.term);
        tracing::info!(%namespace, shard, term, "Received NewTerm request");
        let config = request.options.as_option().map(|options| NewTermConfig {
            notifications_enabled: options.enable_notifications,
            // One that this server doesn't know leaves a database in its own too
            key_sorting: options.key_sorting.as_known().and_then(Into::into),
            features: options.features.iter().copied().collect(),
        });
        let fenced = async {
            let director = &self.slot_ctx.local().director;
            let shard = director.get_or_create(shard, &namespace)?;
            shard.new_term(Some(term), config).await
        };
        let head = fenced
            .await
            .inspect_err(|error| tracing::warn!(shard, term, %error, "NewTerm failed"))?;
        let response = NewTermResponse {
            head_entry_id: head.head_entry_id.into(),
            features_enabled: head.features_enabled,
            commit_offset: Some(head.commit_offset),
            ..NewTermResponse::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }

    /// The shard, which the server opens if no call did, leads its term.
    async fn become_leader(&self, request: Request<RequestView<BecomeLeaderRequest>>) -> Answer {
        let caller = request.caller_gone();
        let request = request.get_ref().reborrow();
        let namespace = String::from_utf8_lossy(request.namespace);
        let (shard, term) = (request.shard, request.term);
        tracing::info!(shard, term, "Received BecomeLeader request");
        let followers = request.follower_maps.iter_unique();
        let followers = followers.map(|(name, head)| FollowerHead {
            name: (*name).to_owned(),
            head_entry_id: EntryId {
                term: head.term,
                offset: head.offset,
                ..EntryId::default()
            },
            commit_offset: request.follower_commit_offsets.get(name).copied(),
        });
        let leadership = Leadership {
            term,
            replication_factor: request.replication_factor,
            followers: followers.collect(),
            features_supported: request.features_supported.to_vec(),
        };
        // The leader waits for its followers no longer than its caller
        let ctx = CancellationToken::new();
        let led = async {
            let director = &self.slot_ctx.local().director;
            let shard = director.get_or_create(shard, &namespace)?;
            shard.become_leader(&ctx, leadership).await
        };
        let led = tokio::select! {
            biased;
            led = led => led,
            never = cancel_with_caller(caller, &ctx) => match never {},
        };
        led.inspect_err(|error| tracing::warn!(shard, term, %error, "BecomeLeader failed"))?;
        Ok(Response::new(
            BecomeLeaderResponse::default().encode_to_bytes(),
        ))
    }

    /// The leader of the shard replicates to one more follower.
    async fn add_follower(&self, request: Request<RequestView<AddFollowerRequest>>) -> Answer {
        let caller = request.caller_gone();
        let request = request.get_ref().reborrow();
        let follower = String::from_utf8_lossy(request.follower_name);
        let (shard, term) = (request.shard, request.term);
        tracing::info!(shard, term, %follower, "Received AddFollower request");
        let head = request.follower_head_entry_id.as_option();
        let head = head.map(|head| EntryId {
            term: head.term,
            offset: head.offset,
            ..EntryId::default()
        });
        let hash_range = |range: &Int32HashRangeView<'_>| Int32HashRange {
            min_hash_inclusive: range.min_hash_inclusive,
            max_hash_inclusive: range.max_hash_inclusive,
            ..Int32HashRange::default()
        };
        let features = request.follower_features.as_option();
        let new_follower = NewFollower {
            term,
            head: FollowerHead {
                name: follower.clone().into_owned(),
                head_entry_id: head.unwrap_or_default(),
                commit_offset: request.follower_commit_offset,
            },
            features_supported: features.map(|features| features.supported.to_vec()),
            observer: request.observer.then(|| Observer {
                target_shard: request.target_shard,
                split_hash_range: request.split_hash_range.as_option().map(hash_range),
                split_parent_hash_range: request
                    .split_parent_hash_range
                    .as_option()
                    .map(hash_range),
            }),
        };
        // It waits for its turn no longer than its caller
        let ctx = CancellationToken::new();
        let added = async {
            // In another role, the shard refuses it once it has checked its term: a call of an earlier one
            // isn't to be tried again
            let leader = self.slot_ctx.local().director.get_leader(shard)?;
            leader.add_follower(&ctx, new_follower).await
        };
        let added = tokio::select! {
            biased;
            added = added => added,
            never = cancel_with_caller(caller, &ctx) => match never {},
        };
        added.inspect_err(|error| {
            tracing::warn!(shard, term, %follower, %error, "AddFollower failed");
        })?;
        Ok(Response::new(
            AddFollowerResponse::default().encode_to_bytes(),
        ))
    }

    /// The leader of the shard stops replicating to an observer, the follower of a split child.
    async fn remove_observer(
        &self,
        request: Request<RequestView<RemoveObserverRequest>>,
    ) -> Answer {
        let caller = request.caller_gone();
        let request = request.get_ref().reborrow();
        let follower = String::from_utf8_lossy(request.follower_name);
        let (shard, term, target_shard) = (request.shard, request.term, request.target_shard);
        tracing::info!(shard, term, %follower, target_shard, "Received RemoveObserver request");
        let ctx = CancellationToken::new();
        let removed = async {
            let leader = self.slot_ctx.local().director.get_leader(shard)?;
            let removed = leader.remove_observer(&ctx, term, &follower, target_shard);
            removed.await
        };
        let removed = tokio::select! {
            biased;
            removed = removed => removed,
            never = cancel_with_caller(caller, &ctx) => match never {},
        };
        removed.inspect_err(|error| {
            tracing::warn!(shard, term, %follower, %error, "RemoveObserver failed");
        })?;
        Ok(Response::new(
            RemoveObserverResponse::default().encode_to_bytes(),
        ))
    }

    /// The leader of the shard stops taking writes, or takes them again.
    async fn freeze_shard(&self, request: Request<RequestView<FreezeShardRequest>>) -> Answer {
        let request = request.get_ref().reborrow();
        let (shard, term, frozen) = (request.shard, request.term, request.frozen);
        tracing::info!(shard, term, frozen, "Received FreezeShard request");
        let head_offset = async {
            let leader = self.slot_ctx.local().director.get_leader(shard)?;
            leader.freeze(term, frozen).await
        };
        let head_offset = head_offset
            .await
            .inspect_err(|error| tracing::warn!(shard, term, %error, "FreezeShard failed"))?;
        let response = FreezeShardResponse {
            head_offset,
            ..FreezeShardResponse::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }

    /// The shard is deleted, and its slot forgets it before the answer. Both go on to their end if the
    /// coordinator gives up on the call: in between, the slot would keep a shard that refuses every
    /// call.
    async fn delete_shard(&self, request: Request<RequestView<DeleteShardRequest>>) -> Answer {
        let (slot_ctx, request) = (self.slot_ctx.clone(), request.into_inner());
        let tasks = Rc::clone(&slot_ctx.local().tasks);
        let deleted = tasks.run(async move {
            let request = request.reborrow();
            let namespace = String::from_utf8_lossy(request.namespace);
            let (shard, term) = (request.shard, request.term);
            let deleted = async {
                let director = &slot_ctx.local().director;
                let shard = director.get_or_create(shard, &namespace)?;
                shard.delete(term).await
            };
            deleted
                .await
                .inspect_err(|error| tracing::warn!(shard, term, %error, "DeleteShard failed"))?;
            // The ctl slot hears of it first, for its count: the call that makes the shard again may ask
            // it, which counts the shard again. This fails only once it has stopped, and so the server
            let ctl = slot_ctx.bridge().mailbox(CTL_SLOT);
            let _ = ctl.mail(ToCtl::Left(Left { shard })).await;
            slot_ctx.local().director.remove(shard);
            Ok(DeleteShardResponse::default().encode_to_bytes())
        });
        let panicked = || Status::internal("the shard ended the call without a status");
        deleted.await.ok_or_else(panicked)?.map(Response::new)
    }

    /// The status of the shard, whatever its role.
    async fn get_status(&self, request: Request<RequestView<GetStatusRequest>>) -> Answer {
        let request = request.get_ref().reborrow();
        let shard = self.slot_ctx.local().director.get(request.shard)?;
        let status = shard.get_status().await?;
        let serving_status = match status.role {
            Role::NotMember => ServingStatus::NOT_MEMBER,
            Role::Fenced => ServingStatus::FENCED,
            Role::Follower => ServingStatus::FOLLOWER,
            Role::Leader => ServingStatus::LEADER,
        };
        let stats = status.stats.map(|stats| ShardStats {
            db_size_bytes: stats.db_size_bytes,
            read_ops_total: stats.read_ops_total,
            write_ops_total: stats.write_ops_total,
            split_filter_pending: stats.split_filter_pending,
            ..ShardStats::default()
        });
        let features = status.term_features.map(|features| TermFeatures {
            features,
            ..TermFeatures::default()
        });
        let response = GetStatusResponse {
            term: status.term,
            status: serving_status.into(),
            head_offset: status.head_offset,
            commit_offset: status.commit_offset,
            shard_stats: stats.into(),
            term_features: features.into(),
            ..GetStatusResponse::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }
}

#[cfg(test)]
#[path = "../../test/data/handler/coordination/mod.rs"]
mod tests;
