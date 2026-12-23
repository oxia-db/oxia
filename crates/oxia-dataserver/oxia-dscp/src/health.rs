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

//! The health service of gRPC, on both ports, as Go's `ClosableHealthServer`
//! ([routing](../../../../../docs/rust/3-routing.md) §9): the coordinator
//! watches it, and the probes of Kubernetes check it.
//!
//! It knows two services: the whole server, whose name is empty, and its
//! readiness. Go keeps the status of each, which the first assignments and
//! the close change. Here nothing keeps them: the slot that accepts the call
//! tells them from its copy of the assignments, which both come to.

use std::fmt;
use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::{Request, Response, Status};
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dsapi::stream::{ReplyStream, stream_replies};
use oxia_dsdp::handler::public::decode_error;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{
    HealthCheckRequest, HealthCheckResponse, HealthListRequest, HealthListResponse,
};
use oxia_proto::services::health::health_server::Health;

/// The service whose status says whether the server is ready for the clients,
/// as Go's `ReadinessProbeService`.
pub const READINESS: &str = "oxia-readiness";

/// The health service of a slot, told from its copy of the assignments.
pub struct HealthService {
    assignments: Rc<ShardAssignmentsDispatcher>,
}

impl HealthService {
    /// The health of the server whose slot has `assignments`.
    #[must_use]
    pub fn new(assignments: Rc<ShardAssignmentsDispatcher>) -> Self {
        HealthService { assignments }
    }
}

impl fmt::Debug for HealthService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HealthService").finish_non_exhaustive()
    }
}

impl Health for HealthService {
    async fn check(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let request = HealthCheckRequest::decode_from_slice(request.get_ref());
        let service = request.map_err(decode_error)?.service;
        let status = get_serving_status(&service, &self.assignments);
        let status = status.ok_or_else(|| Status::not_found("unknown service"))?;
        Ok(Response::new(build_response(status).encode_to_bytes()))
    }

    async fn list(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        HealthListRequest::decode_from_slice(request.get_ref()).map_err(decode_error)?;
        let statuses = ["", READINESS].into_iter().filter_map(|service| {
            let status = get_serving_status(service, &self.assignments)?;
            Some((service.to_owned(), build_response(status)))
        });
        let response = HealthListResponse {
            statuses: statuses.collect(),
            ..Default::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }

    type WatchStream = ReplyStream;

    /// Sends the status of a service, then each one that follows, until the
    /// server closes. A client still busy with a status gets the latest one
    /// next, as from Go's channel of one.
    ///
    /// The close ends the stream once the status that it leaves has gone. In Go
    /// it may end first. The coordinator fences a server that says that it
    /// doesn't serve at once, but one whose stream only ends, not before it has
    /// checked.
    async fn watch(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        let request = HealthCheckRequest::decode_from_slice(request.get_ref());
        let service = request.map_err(decode_error)?.service;
        let assignments = Rc::clone(&self.assignments);
        Ok(Response::new(stream_replies(|replies| async move {
            let mut sent = None;
            loop {
                let status = get_serving_status(&service, &assignments);
                let status = status.unwrap_or(ServingStatus::SERVICE_UNKNOWN);
                if sent != Some(status) {
                    replies.send(build_response(status).encode_to_vec()).await?;
                    sent = Some(status);
                } else if assignments.is_closed() {
                    return Ok(());
                } else {
                    assignments.changed().await;
                }
            }
        })))
    }
}

/// The status of `service`, or None for one that the server doesn't know. The
/// readiness is known from the first assignments, which a standalone server
/// has from the start. Once the server closes, neither serves: in Go, a
/// readiness still unknown then stays so, even if the first assignments come.
fn get_serving_status(
    service: &str,
    assignments: &ShardAssignmentsDispatcher,
) -> Option<ServingStatus> {
    let known = service.is_empty() || service == READINESS && assignments.initialized();
    let status = if assignments.is_closed() {
        ServingStatus::NOT_SERVING
    } else {
        ServingStatus::SERVING
    };
    known.then_some(status)
}

fn build_response(status: ServingStatus) -> HealthCheckResponse {
    HealthCheckResponse {
        status: status.into(),
        ..Default::default()
    }
}

#[cfg(test)]
#[path = "test/health.rs"]
mod tests;
