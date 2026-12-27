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

//! `Health`, the health service of gRPC, on both ports, as Go's `ClosableHealthServer`
//! ([routing](../../../../../../docs/rust/3-routing.md) §9): the coordinator
//! watches it, and the probes of Kubernetes check it.
//!
//! It knows two services: the whole server, whose name is empty, and its
//! readiness. Go keeps the status of each, which the first assignments and
//! the close change. Here nothing keeps them: the ctl slot, which the calls cross to
//! from both ports, tells them from whether it has given the first assignments, and
//! whether its context has ended.

use std::sync::Arc;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::{Request, Response};
use oxia_async::{CancellationToken, Watch};
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{
    HealthCheckRequest, HealthCheckResponse, HealthListRequest, HealthListResponse,
};
use oxia_proto::services::RequestView;
use oxia_proto::services::health::health_server::Health;
use oxia_shard::ShardDirector;

use crate::assignments::Assignments;
use crate::ctl::CtlSlot;
use oxia_stream::{ReplyStream, stream_replies};

/// The service whose status says whether the server is ready for the clients,
/// as Go's `ReadinessProbeService`.
const READINESS: &str = "oxia-readiness";

#[cfg(test)]
#[path = "../../test/ctl/handler/health.rs"]
mod tests;

/// The health service of the server.
#[derive(Debug, Clone)]
pub(in crate::ctl) struct HealthService {
    /// The first version makes the server ready.
    assignments: Watch<Arc<Assignments>>,
    /// The context of the ctl slot, which ends as the server closes, before the data slots stop.
    ctx: CancellationToken,
}

impl HealthService {
    /// The health of the server of `slot`.
    #[must_use]
    pub(in crate::ctl) fn new<D: ShardDirector>(slot: &CtlSlot<D>) -> Self {
        HealthService {
            assignments: slot.assignments().watch(),
            ctx: slot.tasks().ctx().clone(),
        }
    }
}

impl Health for HealthService {
    async fn check(
        &self,
        request: Request<RequestView<HealthCheckRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        let response = check(request.get_ref().reborrow().service, self)?;
        Ok(Response::new(response.encode_to_bytes()))
    }

    async fn list(
        &self,
        _request: Request<RequestView<HealthListRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        let response = list(self);
        Ok(Response::new(response.encode_to_bytes()))
    }

    type WatchStream = ReplyStream;

    async fn watch(
        &self,
        request: Request<RequestView<HealthCheckRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let request = request.into_inner();
        let health = self.clone();
        Ok(Response::new(stream_replies(|replies| async move {
            let send = async |status| replies.send(status).await;
            watch(request.reborrow().service, health, send).await
        })))
    }
}

/// Serves `Check`: answers with the status of `service`.
fn check(service: &str, health: &HealthService) -> Result<HealthCheckResponse, Status> {
    let status = serving_status(service, health);
    let status = status.ok_or_else(|| Status::new(Code::NotFound, "unknown service"))?;
    Ok(response(status))
}

/// Serves `List`: answers with the status of each service.
fn list(health: &HealthService) -> HealthListResponse {
    let statuses = ["", READINESS].into_iter().filter_map(|service| {
        let status = serving_status(service, health)?;
        Some((service.to_owned(), response(status)))
    });
    HealthListResponse {
        statuses: statuses.collect(),
        ..Default::default()
    }
}

/// Serves `Watch`: has `send` send the client the status of `service`, then
/// each one that follows, until the server closes. A client still busy with a
/// status gets the latest one next, as from Go's channel of one.
///
/// The close ends the stream once the status that it leaves has gone. In Go it
/// may end first. The coordinator fences a server that says that it doesn't
/// serve at once, but one whose stream only ends, not before it has checked.
///
/// # Errors
///
/// [`ProtocolError::ResourceUnavailable`] for a watch that comes once the server
/// closes: it gets no status, where Go's may get one as it
/// ends. A client of gRPC watches again at once after a watch that gave it a
/// status, and so would call the server without a pause until it has closed.
/// After one that gave it none, it waits longer each time.
async fn watch(
    service: &str,
    mut health: HealthService,
    mut send: impl AsyncFnMut(Bytes),
) -> Result<(), Status> {
    if health.ctx.is_cancelled() {
        return Err(ProtocolError::ResourceUnavailable.into());
    }
    let mut sent = None;
    loop {
        let status = serving_status(service, &health);
        let status = status.unwrap_or(ServingStatus::SERVICE_UNKNOWN);
        if sent != Some(status) {
            send(response(status).encode_to_bytes()).await;
            sent = Some(status);
        } else if health.ctx.is_cancelled() {
            return Ok(());
        } else {
            // A version that came since the look has a number that the watch hasn't seen: at once
            let next = health.assignments.next();
            health.ctx.run_until_cancelled(next).await;
        }
    }
}

/// The status of `service`, or None for one that the server doesn't know. The
/// readiness is known from the first assignments, which a server that has initial
/// shards has from the start. Once the server closes, neither serves: in Go, a
/// readiness still unknown then stays so, even if the first assignments come.
fn serving_status(service: &str, health: &HealthService) -> Option<ServingStatus> {
    let known = service.is_empty() || service == READINESS && health.assignments.has_version();
    let status = if health.ctx.is_cancelled() {
        ServingStatus::NOT_SERVING
    } else {
        ServingStatus::SERVING
    };
    known.then_some(status)
}

fn response(status: ServingStatus) -> HealthCheckResponse {
    HealthCheckResponse {
        status: status.into(),
        ..Default::default()
    }
}
