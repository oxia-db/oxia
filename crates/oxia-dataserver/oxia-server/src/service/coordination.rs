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
//! `internal_rpc_server.go`: the calls that move a shard between terms and roles, and those
//! for the whole server ([routing](../../../../../docs/rust/3-routing.md) §9).
//!
//! The data slot that accepts a call for the whole server serves it. `Handshake` and
//! `PushShardAssignments` change the whole server: the slot mails the change to the ctl slot,
//! which does one at a time, as Go does under the locks of its manifest and of its dispatcher.
//! What the calls for the whole server log names their client (`peer`), as in Go: at info, the
//! logger leaves out the spans of the calls, which name it too.

use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use buffa::{EnumValue, Message, MessageView};
use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use oxia_ctl::Binding;
use oxia_ctl::error::CtlError;
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::__buffa::view::Int32HashRangeView;
use oxia_proto::io::oxia::proto::v1::{Int32HashRange, ShardAssignments};
use oxia_proto::replication::__buffa::view::EntryIdView;
use oxia_proto::replication::{
    AddFollowerRequestView, AddFollowerResponse, BecomeLeaderRequestView, BecomeLeaderResponse,
    CoordinationShardAssignmentsResponse, DeleteShardRequestView, DeleteShardResponse, EntryId,
    Feature, FreezeShardRequestView, FreezeShardResponse, GetInfoRequest, GetInfoResponse,
    GetStatusRequestView, GetStatusResponse, HandshakeRequest, HandshakeResponse, HandshakeStatus,
    KeySortingType, NewTermOptionsView, NewTermRequestView, NewTermResponse,
    RemoveObserverRequestView, RemoveObserverResponse, ServingStatus, ShardStats, TermFeatures,
};
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordination;
use oxia_shard::error::ShardError;
use oxia_shard::{
    FencedHead, FollowerHead, Leadership, NewFollower, NewTermConfig, Observer, Role, Shard,
    ShardDirector, ShardStatus, Stats, feature,
};
use tracing::field::display;

use super::stream::run_to_end;
use crate::error::decode_error;
use crate::slot::{DataSlot, ToCtl};

/// The service of the coordinator on a data slot.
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

    /// The answer to `request` of `handler`, which goes with the call if the coordinator gives up
    /// on it. The shard goes on without it, but for an election.
    async fn answer(
        &self,
        request: Request<Bytes>,
        handler: impl AsyncFnOnce(&D, &[u8]) -> Result<Bytes, Status>,
    ) -> Result<Response<Bytes>, Status> {
        let director = &**self.slot_ctx.local().director();
        let answer = handler(director, request.get_ref()).await;
        answer.map(Response::new)
    }
}

impl<D: ShardDirector + 'static> OxiaCoordination for CoordinationService<D> {
    /// Binds the server to the instance that the request names, and answers with the features
    /// of the binary.
    ///
    /// An id that isn't UTF-8 is refused. Go binds the server to it, but writes it
    /// in the `MANIFEST` with U+FFFD in place of the bad bytes, and so belongs to
    /// another instance once it restarts.
    async fn handshake(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let peer = request.remote_addr().map(display);
        let request = HandshakeRequest::decode_from_slice(request.get_ref());
        let instance_id = request.map_err(decode_error)?.instance_id;
        tracing::info!(
            peer,
            instance_id = %instance_id.escape_ascii(),
            "Received Handshake request"
        );
        let instance_id = String::from_utf8(instance_id)
            .map_err(|_| Status::invalid_argument("instance id must be UTF-8"))?;
        let bind = |reply| ToCtl::Bind { instance_id, reply };
        let bound = DataSlot::ask_ctl(&self.slot_ctx, bind).await;
        let status = match bound.flatten() {
            Ok(Binding::Bound) => HandshakeStatus::HANDSHAKE_STATUS_BOUND,
            Ok(Binding::AlreadyBound) => HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND,
            Err(CtlError::OtherInstanceId { .. }) => HandshakeStatus::HANDSHAKE_STATUS_MISMATCH,
            Err(error @ (CtlError::Closing | CtlError::EmptyInstanceId)) => {
                return Err(error.into());
            }
            Err(error) => {
                tracing::warn!(peer, %error, "Failed to bind instance id");
                return Err(error.into());
            }
        };
        let response = HandshakeResponse {
            status: status.into(),
            features_supported: list_features(),
            ..HandshakeResponse::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }

    /// Answers with the features of the binary: `Handshake` has replaced it.
    async fn get_info(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        GetInfoRequest::decode_from_slice(request.get_ref()).map_err(decode_error)?;
        let peer = request.remote_addr().map(display);
        tracing::info!(peer, "Received GetInfo request");
        let response = GetInfoResponse {
            features_supported: list_features(),
            ..GetInfoResponse::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }

    /// Gives every data slot the assignments that the requests hold, each version once the one
    /// before it is applied, until the coordinator ends its request, or the server closes.
    ///
    /// The coordinator keeps the stream open, and opens another whenever it ends.
    /// So the close ends it at once, whatever it waits for.
    ///
    /// The answer is an empty message, as the generated service sends one with
    /// `OK`. Go sends none, and its coordinator reads the stream only for its end.
    async fn push_shard_assignments(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<Bytes>, Status> {
        let peer = request.remote_addr().map(display);
        tracing::info!(peer, "Received shard assignment request from coordinator");
        let mut requests = request.into_inner();
        let mut closed = pin!(self.slot_ctx.local().assignments().closed());
        let mut pushed = pin!(async {
            while let Some(message) = requests.message().await? {
                let assignments = ShardAssignments::decode_from_slice(&message);
                let assignments = Box::new(assignments.map_err(decode_error)?);
                let assign = |reply| ToCtl::Assign { assignments, reply };
                DataSlot::ask_ctl(&self.slot_ctx, assign).await??;
            }
            Ok(())
        });
        let ended = poll_fn(|cx| match closed.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Ok(())),
            Poll::Pending => pushed.as_mut().poll(cx),
        });
        ended.await.inspect_err(|error: &Status| {
            tracing::warn!(peer, %error, "Failed to provide shards assignments updates");
        })?;
        let response = CoordinationShardAssignmentsResponse::default();
        Ok(Response::new(response.encode_to_bytes()))
    }

    async fn new_term(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.answer(request, new_term).await
    }

    async fn become_leader(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.answer(request, become_leader).await
    }

    async fn add_follower(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.answer(request, add_follower).await
    }

    async fn remove_observer(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.answer(request, remove_observer).await
    }

    async fn freeze_shard(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.answer(request, freeze_shard).await
    }

    async fn delete_shard(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let (slot_ctx, message) = (self.slot_ctx.clone(), request.into_inner());
        let deleted = run_to_end(self.slot_ctx.local().runtime(), async move {
            // Both steps, so that no client that goes away leaves a deleted shard
            // in its slot
            let leave = async |shard| DataSlot::release_shard(&slot_ctx, shard).await;
            delete_shard(&**slot_ctx.local().director(), &message, leave).await
        });
        deleted.await.map(Response::new)
    }

    async fn get_status(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.answer(request, get_status).await
    }
}

/// The features that the server announces to the coordinator: those that the
/// binary supports.
fn list_features() -> Vec<EnumValue<Feature>> {
    feature::SUPPORTED.map(EnumValue::from).into()
}

/// The shard, which it opens if no call did, takes the term.
async fn new_term(director: &impl ShardDirector, message: &[u8]) -> Result<Bytes, Status> {
    let request = NewTermRequestView::decode_view(message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    let (shard, term) = (request.shard, request.term);
    tracing::info!(%namespace, shard, term, "Received NewTerm request");
    let config = request.options.as_option().map(new_term_config);
    let fenced = async {
        let shard = director.get(shard, None)?;
        shard.new_term(&namespace, term, config).await
    };
    let head = fenced
        .await
        .inspect_err(|error| tracing::warn!(shard, term, %error, "NewTerm failed"))?;
    Ok(new_term_response(head).encode_to_bytes())
}

/// The shard, which it opens if no call did, leads its term. Dropped, it stops waiting for its
/// followers, as Go's leader, which waits for them with the context of the call.
async fn become_leader(director: &impl ShardDirector, message: &[u8]) -> Result<Bytes, Status> {
    let request = BecomeLeaderRequestView::decode_view(message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    let (shard, term) = (request.shard, request.term);
    tracing::info!(shard, term, "Received BecomeLeader request");
    let leadership = leadership(&request);
    let led = async {
        let shard = director.get(shard, None)?;
        shard.become_leader(&namespace, leadership).await
    };
    led.await
        .inspect_err(|error| tracing::warn!(shard, term, %error, "BecomeLeader failed"))?;
    Ok(BecomeLeaderResponse::default().encode_to_bytes())
}

/// The shard `id`, for a call that only its leader takes, as Go's `GetLeader`: `NotLeader` if it
/// isn't here. In another role, the shard refuses the call itself, as it comes to it, once it has
/// checked its term: a call of an earlier one isn't to be tried again.
fn get_leader<D: ShardDirector>(director: &D, id: i64) -> Result<Rc<D::Shard>, ShardError> {
    director.get(id, None).map_err(|error| match error {
        ShardError::NotMember => ShardError::NotLeader {
            role: Role::NotMember,
        },
        error => error,
    })
}

/// The leader of the shard replicates to one more follower.
async fn add_follower(director: &impl ShardDirector, message: &[u8]) -> Result<Bytes, Status> {
    let request = AddFollowerRequestView::decode_view(message).map_err(decode_error)?;
    let follower = String::from_utf8_lossy(request.follower_name);
    let (shard, term) = (request.shard, request.term);
    tracing::info!(shard, term, %follower, "Received AddFollower request");
    let added = async {
        let leader = get_leader(director, shard)?;
        leader.add_follower(new_follower(&request)).await
    };
    added.await.inspect_err(|error| {
        tracing::warn!(shard, term, %follower, %error, "AddFollower failed");
    })?;
    Ok(AddFollowerResponse::default().encode_to_bytes())
}

/// The leader of the shard stops replicating to an observer, the follower of a split child.
async fn remove_observer(director: &impl ShardDirector, message: &[u8]) -> Result<Bytes, Status> {
    let request = RemoveObserverRequestView::decode_view(message).map_err(decode_error)?;
    let follower = String::from_utf8_lossy(request.follower_name);
    let (shard, term, target_shard) = (request.shard, request.term, request.target_shard);
    tracing::info!(shard, term, %follower, target_shard, "Received RemoveObserver request");
    let removed = async {
        let leader = get_leader(director, shard)?;
        leader.remove_observer(term, &follower, target_shard).await
    };
    removed.await.inspect_err(|error| {
        tracing::warn!(shard, term, %follower, %error, "RemoveObserver failed");
    })?;
    Ok(RemoveObserverResponse::default().encode_to_bytes())
}

/// The leader of the shard stops taking writes, or takes them again.
async fn freeze_shard(director: &impl ShardDirector, message: &[u8]) -> Result<Bytes, Status> {
    let request = FreezeShardRequestView::decode_view(message).map_err(decode_error)?;
    let (shard, term, frozen) = (request.shard, request.term, request.frozen);
    tracing::info!(shard, term, frozen, "Received FreezeShard request");
    let head_offset = async {
        let leader = get_leader(director, shard)?;
        leader.freeze(term, frozen).await
    };
    let head_offset = head_offset
        .await
        .inspect_err(|error| tracing::warn!(shard, term, %error, "FreezeShard failed"))?;
    let response = FreezeShardResponse {
        head_offset,
        ..FreezeShardResponse::default()
    };
    Ok(response.encode_to_bytes())
}

/// The shard is deleted, and then leaves its slot with `leave`, before the answer: the caller
/// must have the director [remove](ShardDirector::remove) it there. A call dropped in between
/// leaves a shard that refuses every call, so this one must run to its end.
async fn delete_shard(
    director: &impl ShardDirector,
    message: &[u8],
    leave: impl AsyncFnOnce(i64),
) -> Result<Bytes, Status> {
    let request = DeleteShardRequestView::decode_view(message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    let (shard, term) = (request.shard, request.term);
    let deleted = async {
        let shard = director.get(shard, None)?;
        shard.delete(&namespace, term).await
    };
    deleted
        .await
        .inspect_err(|error| tracing::warn!(shard, term, %error, "DeleteShard failed"))?;
    leave(shard).await;
    Ok(DeleteShardResponse::default().encode_to_bytes())
}

/// The status of the shard, whatever its role.
async fn get_status(director: &impl ShardDirector, message: &[u8]) -> Result<Bytes, Status> {
    let request = GetStatusRequestView::decode_view(message).map_err(decode_error)?;
    let shard = director.get(request.shard, None)?;
    let status = shard.get_status().await?;
    Ok(get_status_response(status).encode_to_bytes())
}

/// The encoder of the keys of `key_sorting`, or none for one that the data
/// server doesn't know, which leaves a database in its own.
pub(crate) fn key_encoder(key_sorting: EnumValue<KeySortingType>) -> Option<Encoder> {
    match key_sorting.as_known() {
        Some(KeySortingType::NATURAL) => Some(Encoder::Natural),
        Some(KeySortingType::HIERARCHICAL) => Some(Encoder::Hierarchical),
        _ => None,
    }
}

fn new_term_config(options: &NewTermOptionsView<'_>) -> NewTermConfig {
    NewTermConfig {
        notifications_enabled: options.enable_notifications,
        key_sorting: key_encoder(options.key_sorting),
        features: options.features.iter().copied().collect(),
    }
}

fn new_term_response(head: FencedHead) -> NewTermResponse {
    NewTermResponse {
        head_entry_id: head.head_entry_id.into(),
        features_enabled: head.features_enabled,
        commit_offset: Some(head.commit_offset),
        ..NewTermResponse::default()
    }
}

fn leadership(request: &BecomeLeaderRequestView<'_>) -> Leadership {
    Leadership {
        term: request.term,
        replication_factor: request.replication_factor,
        followers: request
            .follower_maps
            .iter_unique()
            .map(|(name, head_entry_id)| FollowerHead {
                name: (*name).to_owned(),
                head_entry_id: entry_id(head_entry_id),
                commit_offset: request.follower_commit_offsets.get(name).copied(),
            })
            .collect(),
        features_supported: request.features_supported.to_vec(),
    }
}

fn new_follower(request: &AddFollowerRequestView<'_>) -> NewFollower {
    NewFollower {
        term: request.term,
        head: FollowerHead {
            name: String::from_utf8_lossy(request.follower_name).into_owned(),
            head_entry_id: request
                .follower_head_entry_id
                .as_option()
                .map(entry_id)
                .unwrap_or_default(),
            commit_offset: request.follower_commit_offset,
        },
        features_supported: request
            .follower_features
            .as_option()
            .map(|features| features.supported.to_vec()),
        observer: request.observer.then(|| Observer {
            target_shard: request.target_shard,
            split_hash_range: request.split_hash_range.as_option().map(hash_range),
            split_parent_hash_range: request.split_parent_hash_range.as_option().map(hash_range),
        }),
    }
}

fn get_status_response(status: ShardStatus) -> GetStatusResponse {
    GetStatusResponse {
        term: status.term,
        status: serving_status(status.role).into(),
        head_offset: status.head_offset,
        commit_offset: status.commit_offset,
        shard_stats: status.stats.map(shard_stats).into(),
        term_features: status
            .term_features
            .map(|features| TermFeatures {
                features,
                ..TermFeatures::default()
            })
            .into(),
        ..GetStatusResponse::default()
    }
}

fn serving_status(role: Role) -> ServingStatus {
    match role {
        Role::NotMember => ServingStatus::NOT_MEMBER,
        Role::Fenced => ServingStatus::FENCED,
        Role::Follower => ServingStatus::FOLLOWER,
        Role::Leader => ServingStatus::LEADER,
    }
}

fn shard_stats(stats: Stats) -> ShardStats {
    ShardStats {
        db_size_bytes: stats.db_size_bytes,
        read_ops_total: stats.read_ops_total,
        write_ops_total: stats.write_ops_total,
        split_filter_pending: stats.split_filter_pending,
        ..ShardStats::default()
    }
}

fn entry_id(view: &EntryIdView<'_>) -> EntryId {
    EntryId {
        term: view.term,
        offset: view.offset,
        ..EntryId::default()
    }
}

fn hash_range(view: &Int32HashRangeView<'_>) -> Int32HashRange {
    Int32HashRange {
        min_hash_inclusive: view.min_hash_inclusive,
        max_hash_inclusive: view.max_hash_inclusive,
        ..Int32HashRange::default()
    }
}

#[cfg(test)]
#[path = "../test/service/coordination/mod.rs"]
mod tests;
