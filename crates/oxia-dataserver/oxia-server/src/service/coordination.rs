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

use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use buffa::{EnumValue, Message, MessageView};
use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::routing::SlotId;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use oxia_ctl::error::ManifestError;
use oxia_ctl::{Assignments, ToCtl};
use oxia_dsdp::error::ShardError;
use oxia_dsdp::feature;
use oxia_dsdp::rpc::ReplicationRpc;
use oxia_dsdp::shard::director::ShardDirector;
use oxia_dsdp::shard::term::{
    FencedHead, FollowerHead, Leadership, NewFollower, Observer, Role, ShardStatus, Stats,
    TermConfig,
};
use oxia_error::{Code, ProtocolError};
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
use roble::Fs;
use tokio::sync::oneshot;

use crate::error::decode_error;
use crate::slot::{Data, DataSlot};
use crate::stream::{change, run_to_end, run_to_end_with};

/// The service of the coordinator on a data slot.
#[derive(Debug)]
pub(crate) struct CoordinationService<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<Data<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> CoordinationService<F, R> {
    /// The service of the calls that the slot of `slot_ctx` runs.
    #[must_use]
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>) -> Self {
        CoordinationService { slot_ctx }
    }

    /// The answer to `request` of `handler`, which changes a shard.
    async fn change<H>(
        &self,
        request: Request<Bytes>,
        handler: H,
    ) -> Result<Response<Bytes>, Status>
    where
        H: AsyncFnOnce(&ShardDirector<F, R>, &[u8]) -> Result<Bytes, Status> + 'static,
    {
        let slot = self.slot_ctx.local();
        change(slot.runtime(), slot.director(), request, handler).await
    }

    /// Asks the ctl slot for a change of the server.
    async fn ask_ctl<T>(
        &self,
        change: impl FnOnce(oneshot::Sender<Result<T, ProtocolError>>) -> ToCtl,
    ) -> Result<T, ProtocolError> {
        let (reply, answer) = oneshot::channel();
        let ctl = self.slot_ctx.bridge().mailbox(SlotId::new(0));
        // Fails, as the answer then does, if the ctl slot has stopped
        let _ = ctl.mail(change(reply)).await;
        let answered = answer.await;
        answered.unwrap_or(Err(ProtocolError::ResourceUnavailable))
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> OxiaCoordination for CoordinationService<F, R> {
    /// Binds the server to the instance that the request names, and answers with the features
    /// of the binary.
    ///
    /// An id that isn't UTF-8 is refused. Go binds the server to it, but writes it
    /// in the `MANIFEST` with U+FFFD in place of the bad bytes, and so belongs to
    /// another instance once it restarts.
    async fn handshake(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let request = HandshakeRequest::decode_from_slice(request.get_ref());
        let instance_id = request.map_err(decode_error)?.instance_id;
        tracing::info!(instance_id = %instance_id.escape_ascii(), "Received Handshake request");
        let instance_id = String::from_utf8(instance_id)
            .map_err(|_| Status::invalid_argument("instance id must be UTF-8"))?;
        let bound = self.ask_ctl(|reply| ToCtl::Bind { instance_id, reply });
        let status = match bound.await? {
            Ok(true) => HandshakeStatus::HANDSHAKE_STATUS_BOUND,
            Ok(false) => HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND,
            Err(ManifestError::OtherInstanceId { .. }) => {
                HandshakeStatus::HANDSHAKE_STATUS_MISMATCH
            }
            Err(error @ ManifestError::EmptyInstanceId) => {
                return Err(Status::invalid_argument(error.to_string()));
            }
            Err(error) => {
                tracing::warn!(%error, "Failed to bind instance id");
                // As grpc-go answers an error that is no status
                return Err(Status::new(Code::Unknown, error.to_string()));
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
        tracing::info!("Received GetInfo request");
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
        tracing::info!("Received shard assignment request from coordinator");
        let mut requests = request.into_inner();
        let mut closed = pin!(self.slot_ctx.local().assignments().closed());
        let mut pushed = pin!(async {
            while let Some(message) = requests.message().await? {
                let message =
                    ShardAssignments::decode_from_slice(&message).map_err(decode_error)?;
                let assignments = Box::new(Assignments::from(message));
                let assigned = self.ask_ctl(|reply| ToCtl::Assign { assignments, reply });
                assigned.await?;
            }
            Ok(())
        });
        let ended = poll_fn(|cx| match closed.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Ok(())),
            Poll::Pending => pushed.as_mut().poll(cx),
        });
        ended.await.inspect_err(|error: &Status| {
            tracing::warn!(%error, "Failed to provide shards assignments updates");
        })?;
        let response = CoordinationShardAssignmentsResponse::default();
        Ok(Response::new(response.encode_to_bytes()))
    }

    async fn new_term(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, new_term).await
    }

    async fn become_leader(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let slot = self.slot_ctx.local();
        let (director, message) = (Rc::clone(slot.director()), request.into_inner());
        let led = run_to_end_with(slot.runtime(), |client_gone| async move {
            become_leader(&director, &message, client_gone).await
        });
        led.await.map(Response::new)
    }

    async fn add_follower(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, add_follower).await
    }

    async fn remove_observer(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, remove_observer).await
    }

    async fn freeze_shard(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, freeze_shard).await
    }

    async fn delete_shard(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let (slot_ctx, message) = (self.slot_ctx.clone(), request.into_inner());
        let deleted = run_to_end(self.slot_ctx.local().runtime(), async move {
            // Both steps, so that no client that goes away leaves a deleted shard
            // in its slot
            let leave = async |shard| DataSlot::release_shard(&slot_ctx, shard).await;
            delete_shard(slot_ctx.local().director(), &message, leave).await
        });
        deleted.await.map(Response::new)
    }

    async fn get_status(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let director = self.slot_ctx.local().director();
        let status = get_status(director, request.get_ref());
        status.await.map(Response::new)
    }
}

/// The features that the server announces to the coordinator: those that the
/// binary supports.
fn list_features() -> Vec<EnumValue<Feature>> {
    feature::SUPPORTED.map(EnumValue::from).into()
}

/// The shard, which it opens if no call did, takes the term.
async fn new_term<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = NewTermRequestView::decode_view(message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    let (shard, term) = (request.shard, request.term);
    tracing::info!(%namespace, shard, term, "Received NewTerm request");
    let config = request.options.as_option().map(term_config);
    let handle = director.opened(shard)?;
    let head = handle.new_term(&namespace, term, config.as_ref()).await;
    let head = head.inspect_err(|error| tracing::warn!(shard, term, %error, "NewTerm failed"))?;
    Ok(new_term_response(head).encode_to_bytes())
}

/// The shard, which it opens if no call did, leads its term, unless `client_gone` completes
/// first: the coordinator cancelled the call, and Go's leader waits for its followers with the
/// context of the call.
async fn become_leader<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
    client_gone: impl Future<Output = ()>,
) -> Result<Bytes, Status> {
    let request = BecomeLeaderRequestView::decode_view(message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    let (shard, term) = (request.shard, request.term);
    tracing::info!(shard, term, "Received BecomeLeader request");
    let handle = director.opened(shard)?;
    let leadership = leadership(&request);
    let led = handle.become_leader(&namespace, &leadership, client_gone);
    let led = led.await;
    led.inspect_err(|error| tracing::warn!(shard, term, %error, "BecomeLeader failed"))?;
    Ok(BecomeLeaderResponse::default().encode_to_bytes())
}

/// The leader of the shard replicates to one more follower.
async fn add_follower<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = AddFollowerRequestView::decode_view(message).map_err(decode_error)?;
    let follower = String::from_utf8_lossy(request.follower_name);
    let (shard, term) = (request.shard, request.term);
    tracing::info!(shard, term, %follower, "Received AddFollower request");
    let leader = director.leader(shard).inspect_err(|error| {
        tracing::warn!(shard, %follower, %error, "AddFollower failed: could not get the shard");
    })?;
    let added = leader.add_follower(&new_follower(&request)).await;
    added.inspect_err(|error| {
        tracing::warn!(shard, term, %follower, %error, "AddFollower failed");
    })?;
    Ok(AddFollowerResponse::default().encode_to_bytes())
}

/// The leader of the shard stops replicating to an observer, the follower of a split child.
async fn remove_observer<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = RemoveObserverRequestView::decode_view(message).map_err(decode_error)?;
    let follower = String::from_utf8_lossy(request.follower_name);
    let (shard, term, target_shard) = (request.shard, request.term, request.target_shard);
    tracing::info!(shard, term, %follower, target_shard, "Received RemoveObserver request");
    let leader = director.leader(shard).inspect_err(|error| {
        tracing::warn!(shard, %follower, %error, "RemoveObserver failed: could not get the shard");
    })?;
    let removed = leader.remove_observer(term, &follower, target_shard).await;
    removed.inspect_err(|error| {
        tracing::warn!(shard, term, %follower, %error, "RemoveObserver failed");
    })?;
    Ok(RemoveObserverResponse::default().encode_to_bytes())
}

/// The leader of the shard stops taking writes, or takes them again.
async fn freeze_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = FreezeShardRequestView::decode_view(message).map_err(decode_error)?;
    let (shard, term, frozen) = (request.shard, request.term, request.frozen);
    tracing::info!(shard, term, frozen, "Received FreezeShard request");
    let leader = director.leader(shard).inspect_err(|error| {
        tracing::warn!(shard, %error, "FreezeShard failed: could not get the shard");
    })?;
    let head_offset = leader.freeze(term, frozen).await;
    let head_offset = head_offset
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
async fn delete_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
    leave: impl AsyncFnOnce(i64),
) -> Result<Bytes, Status> {
    let request = DeleteShardRequestView::decode_view(message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    let shard = director.opened(request.shard)?;
    shard.delete(&namespace, request.term).await?;
    leave(request.shard).await;
    Ok(DeleteShardResponse::default().encode_to_bytes())
}

/// The status of the shard, whatever its role.
async fn get_status<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = GetStatusRequestView::decode_view(message).map_err(decode_error)?;
    let shard = director.leader(request.shard);
    let shard = shard.map_err(|error| match error {
        ShardError::NotLeader { .. } => ShardError::NotMember,
        error => error,
    })?;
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

fn term_config(options: &NewTermOptionsView<'_>) -> TermConfig {
    TermConfig {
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
