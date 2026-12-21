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
//! the close change. Here nothing keeps them: the core that accepts the call
//! tells them from its copy of the assignments, which both come to.

use buffa::Message;
use oxia_error::{Code, Status};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{
    HealthCheckRequest, HealthCheckResponse, HealthListRequest, HealthListResponse,
};
use oxia_rpc::grpc_server::{Call, Responses};

use super::method::{Method, decode_status};
use crate::assignment::ShardAssignmentsDispatcher;

#[cfg(test)]
#[path = "../test/router/health.rs"]
mod tests;

/// The full name of the health service.
pub(super) const SERVICE: &str = "grpc.health.v1.Health";

/// The service whose status says whether the server is ready for the clients,
/// as Go's `ReadinessProbeService`.
const READINESS: &str = "oxia-readiness";

/// Serves a call to `method` of the health service, whose request is
/// `message`, from the core's copy of the `assignments`.
pub(super) async fn serve(
    method: &Method,
    message: &[u8],
    assignments: &ShardAssignmentsDispatcher,
    mut call: Call,
) -> Result<(), Status> {
    let response = match method.name {
        "Watch" => return watch(message, assignments, &mut call.responses).await,
        "List" => list(message, assignments)?.encode_to_vec(),
        // `Check`, the last one
        _ => check(message, assignments)?.encode_to_vec(),
    };
    call.responses.send(response.into()).await
}

/// Serves `Check`: answers with the status of the service that `message`
/// names.
fn check(
    message: &[u8],
    assignments: &ShardAssignmentsDispatcher,
) -> Result<HealthCheckResponse, Status> {
    let request = HealthCheckRequest::decode_from_slice(message).map_err(decode_status)?;
    let status = serving_status(&request.service, assignments);
    let status = status.ok_or_else(|| Status::new(Code::NotFound, "unknown service"))?;
    Ok(response(status))
}

/// Serves `List`, whose request is `message`: answers with the status of each
/// service.
fn list(
    message: &[u8],
    assignments: &ShardAssignmentsDispatcher,
) -> Result<HealthListResponse, Status> {
    HealthListRequest::decode_from_slice(message).map_err(decode_status)?;
    let statuses = ["", READINESS].into_iter().filter_map(|service| {
        let status = serving_status(service, assignments)?;
        Some((service.to_owned(), response(status)))
    });
    Ok(HealthListResponse {
        statuses: statuses.collect(),
        ..Default::default()
    })
}

/// Serves `Watch`: sends the status of the service that `message` names, then
/// each one that follows, until the server closes. A client still busy with a
/// status gets the latest one next, as from Go's channel of one.
///
/// The close ends the stream once the status that it leaves has gone. In Go it
/// may end first. The coordinator fences a server that says that it doesn't
/// serve at once, but one whose stream only ends, not before it has checked.
async fn watch(
    message: &[u8],
    assignments: &ShardAssignmentsDispatcher,
    responses: &mut Responses,
) -> Result<(), Status> {
    let request = HealthCheckRequest::decode_from_slice(message).map_err(decode_status)?;
    let mut sent = None;
    loop {
        let status = serving_status(&request.service, assignments);
        let status = status.unwrap_or(ServingStatus::SERVICE_UNKNOWN);
        if sent != Some(status) {
            let response = response(status).encode_to_vec();
            responses.send(response.into()).await?;
            sent = Some(status);
        } else if assignments.is_closed() {
            return Ok(());
        } else {
            assignments.changed().await;
        }
    }
}

/// The status of `service`, or None for one that the server doesn't know. The
/// readiness is known from the first assignments, which a standalone server
/// has from the start. Once the server closes, neither serves: in Go, a
/// readiness still unknown then stays so, even if the first assignments come.
fn serving_status(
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

fn response(status: ServingStatus) -> HealthCheckResponse {
    HealthCheckResponse {
        status: status.into(),
        ..Default::default()
    }
}
