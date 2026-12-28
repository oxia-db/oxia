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

//! `Health`, the health service of gRPC, on both ports, as grpc-go's health server: the probes of
//! Kubernetes check it.
//!
//! It knows one service, the whole coordinator, whose name is empty. It serves until it closes, whether it
//! leads or not: a standby answers its calls too.

use buffa::Message;
use bytes::Bytes;
use grpc_compio::{Request, Response};
use oxia_async::CancellationToken;
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{
    HealthCheckRequest, HealthCheckResponse, HealthListRequest, HealthListResponse,
};
use oxia_proto::services::RequestView;
use oxia_proto::services::health::health_server::Health;
use oxia_stream::{ReplyStream, stream_replies};

#[cfg(test)]
#[path = "../test/handler/health.rs"]
mod tests;

/// The health service of a coordinator, whose context ends as it closes, before its ports stop.
#[derive(Debug)]
pub(crate) struct HealthService(CancellationToken);

impl HealthService {
    pub(crate) fn new(ctx: CancellationToken) -> Self {
        HealthService(ctx)
    }
}

impl Health for HealthService {
    async fn check(
        &self,
        request: Request<RequestView<HealthCheckRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        if !request.get_ref().reborrow().service.is_empty() {
            return Err(Status::new(Code::NotFound, "unknown service"));
        }
        let response = response(serving_status(&self.0));
        Ok(Response::new(response.encode_to_bytes()))
    }

    async fn list(
        &self,
        _: Request<RequestView<HealthListRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        let response = HealthListResponse {
            statuses: [(String::new(), response(serving_status(&self.0)))].into(),
            ..Default::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }

    type WatchStream = ReplyStream;

    /// Sends the status of the service, then that the coordinator closes, which ends the stream. A watch that
    /// comes once it closes gets no status, but the error `ResourceUnavailable`: a client of gRPC watches
    /// again at once after a watch that gave it one, and would call without a pause until the port stops.
    async fn watch(
        &self,
        request: Request<RequestView<HealthCheckRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let ctx = self.0.clone();
        if ctx.is_cancelled() {
            return Err(ProtocolError::ResourceUnavailable.into());
        }
        let is_known = request.get_ref().reborrow().service.is_empty();
        Ok(Response::new(stream_replies(|replies| async move {
            let status = if is_known {
                ServingStatus::SERVING
            } else {
                ServingStatus::SERVICE_UNKNOWN
            };
            replies.send(response(status).encode_to_bytes()).await;
            ctx.cancelled().await;
            if is_known {
                let closing = response(ServingStatus::NOT_SERVING);
                replies.send(closing.encode_to_bytes()).await;
            }
            Ok(())
        })))
    }
}

fn serving_status(ctx: &CancellationToken) -> ServingStatus {
    if ctx.is_cancelled() {
        ServingStatus::NOT_SERVING
    } else {
        ServingStatus::SERVING
    }
}

fn response(status: ServingStatus) -> HealthCheckResponse {
    HealthCheckResponse {
        status: status.into(),
        ..Default::default()
    }
}
