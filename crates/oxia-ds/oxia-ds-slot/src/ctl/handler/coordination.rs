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

//! The service of the ctl slot: the calls of `OxiaCoordination` for the whole server, from
//! `internal_rpc_server.go`, which cross from the internal port of the data slots
//! ([routing](../../../../../../docs/rust/3-routing.md) §9).
//!
//! What they log names their client (`peer`), as in Go: at info, the logger leaves out the spans of
//! the calls, which name it too.

use buffa::{EnumValue, Message};
use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use oxia_ds_shard::{ShardDirector, feature};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_proto::replication::{
    CoordinationShardAssignmentsResponse, GetInfoRequest, GetInfoResponse, HandshakeRequest,
    HandshakeResponse, HandshakeStatus,
};
use oxia_proto::services::RequestView;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordination;
use tracing::field::display;

use crate::ctl::CtlSlot;
use crate::ctl::manifest::Binding;
use crate::error::SlotError;

#[cfg(test)]
#[path = "../../test/ctl/handler/coordination/mod.rs"]
mod tests;

/// The answer to a call: the encoding of its response, or the status that it ends with.
type Answer = Result<Response<Bytes>, Status>;

/// The service of the ctl slot. It answers `Unimplemented` to the calls of a shard, which the data
/// slots serve.
#[derive(Debug)]
pub(in crate::ctl) struct CtlService<D: ShardDirector + 'static> {
    slot_ctx: SlotContext<CtlSlot<D>>,
}

impl<D: ShardDirector + 'static> CtlService<D> {
    pub(in crate::ctl) fn new(slot_ctx: SlotContext<CtlSlot<D>>) -> Self {
        CtlService { slot_ctx }
    }
}

impl<D: ShardDirector + 'static> OxiaCoordination for CtlService<D> {
    /// Binds the server to the instance that the request names, and answers with the features
    /// of the binary.
    ///
    /// An id that isn't UTF-8 is refused. Go binds the server to it, but writes it
    /// in the `MANIFEST` with U+FFFD in place of the bad bytes, and so belongs to
    /// another instance once it restarts.
    async fn handshake(&self, request: Request<RequestView<HandshakeRequest>>) -> Answer {
        let peer = request.remote_addr().map(display);
        let instance_id = request.get_ref().reborrow().instance_id;
        tracing::info!(
            peer,
            instance_id = %instance_id.escape_ascii(),
            "Received Handshake request"
        );
        let instance_id = String::from_utf8(instance_id.to_vec())
            .map_err(|_| Status::invalid_argument("instance id must be UTF-8"))?;
        let slot_ctx = self.slot_ctx.clone();
        // Even if the coordinator goes away: the write of the MANIFEST isn't cut halfway
        let tasks = &self.slot_ctx.local().tasks;
        let bound = tasks.run(async move { slot_ctx.local().bind(&instance_id).await });
        let panicked = || Status::internal("the shard ended the call without a status");
        let status = match bound.await.ok_or_else(panicked)? {
            Ok(Binding::Bound) => HandshakeStatus::HANDSHAKE_STATUS_BOUND,
            Ok(Binding::AlreadyBound) => HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND,
            Err(SlotError::InstanceIdMismatch { .. }) => HandshakeStatus::HANDSHAKE_STATUS_MISMATCH,
            Err(error @ (SlotError::ServerClosing | SlotError::InstanceIdEmpty)) => {
                return Err(error.into());
            }
            Err(error) => {
                tracing::warn!(peer, %error, "Failed to bind instance id");
                return Err(error.into());
            }
        };
        let response = HandshakeResponse {
            status: status.into(),
            features_supported: feature::SUPPORTED.map(EnumValue::from).into(),
            ..HandshakeResponse::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }

    /// Answers with the features of the binary: `Handshake` has replaced it.
    async fn get_info(&self, request: Request<RequestView<GetInfoRequest>>) -> Answer {
        let peer = request.remote_addr().map(display);
        tracing::info!(peer, "Received GetInfo request");
        let response = GetInfoResponse {
            features_supported: feature::SUPPORTED.map(EnumValue::from).into(),
            ..GetInfoResponse::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }

    /// Gives every data slot the assignments that the requests hold, each version in its turn, until
    /// the coordinator ends its request, or the server closes.
    ///
    /// The coordinator keeps the stream open, and opens another whenever it ends, on which it sends
    /// the latest version again. So the close ends it at once, whatever it waits for.
    ///
    /// Only the newest stream counts, and ends the one before with `Aborted`: that one is of a
    /// coordinator that was replaced, and may not know it yet, or is one that its coordinator gave up. Its
    /// next version would overwrite the right one. If it still leads, it opens another. Go takes the
    /// versions of all of them.
    ///
    /// The answer is an empty message, as the generated service sends one with
    /// `OK`. Go sends none, and its coordinator reads the stream only for its end.
    async fn push_shard_assignments(
        &self,
        request: Request<Streaming<ShardAssignments>>,
    ) -> Answer {
        let peer = request.remote_addr().map(display);
        tracing::info!(peer, "Received shard assignment request from coordinator");
        let mut requests = request.into_inner();
        let slot = self.slot_ctx.local();
        let ctx = slot.tasks.ctx().child_token();
        slot.pushing.replace(ctx.clone()).cancel();
        let pushed = async {
            while let Some(assignments) = requests.message().await? {
                slot.assign(assignments)?;
            }
            Ok(())
        };
        let ended = tokio::select! {
            // First, or a version that is here already would still overwrite one of the newer stream
            biased;
            () = ctx.cancelled() => if slot.tasks.is_closing() {
                Ok(())
            } else {
                Err(Status::aborted("a newer stream pushes the assignments"))
            },
            ended = pushed => ended,
        };
        ended.inspect_err(|error: &Status| {
            tracing::warn!(peer, %error, "Failed to provide shards assignments updates");
        })?;
        let response = CoordinationShardAssignmentsResponse::default();
        Ok(Response::new(response.encode_to_bytes()))
    }
}
