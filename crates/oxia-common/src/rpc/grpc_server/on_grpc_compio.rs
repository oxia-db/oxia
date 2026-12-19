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
//! A [`Service`] served by grpc-compio, on the sockets of TCP: the server
//! sends it every call, as the services' router checks the method itself, and
//! counts the calls under go-grpc-prometheus' names.

use std::rc::Rc;
use std::time::Duration;

use grpc_compio::server::Call as CompioCall;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, CallType};
use http::{Request, Uri};
use oxia_runtime::Instant;

use super::{Call, Requests, RequestsInner, Responses, ResponsesInner, Service};
use crate::constant::MAX_GRPC_FRAME_SIZE;
use crate::rpc::grpc::code_of;
use crate::rpc::grpcmetrics::{self, MethodMetrics, RpcType};

/// A [`Service`] as grpc-compio's catch-all service.
pub(super) struct Adapter<S>(pub(super) Rc<S>);

impl<S: Service> grpc_compio::server::Service for Adapter<S> {
    async fn call(&self, mut call: CompioCall) -> grpc_compio::Status {
        let uri = call.method().parse::<Uri>().unwrap_or_default();
        let deadline = call.deadline().map(Instant::from_std);
        let peer = call.remote_addr();
        let (headers, _) = call.take_parts();
        let (mut head, ()) = Request::new(()).into_parts();
        head.uri = uri;
        head.headers = headers;
        let CompioCall {
            mut requests,
            responses,
            ..
        } = call;
        requests.set_max_message_size(MAX_GRPC_FRAME_SIZE);
        let call = Call {
            head,
            peer,
            deadline,
            requests: Requests {
                inner: RequestsInner::Compio(requests),
            },
            responses: Responses {
                inner: ResponsesInner::Compio(responses),
            },
        };
        self.0.call(call).await.into_compio()
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        let call_type = match self.0.rpc_type(method)? {
            RpcType::Unary => CallType::Unary,
            RpcType::ClientStream => CallType::ClientStreaming,
            RpcType::ServerStream => CallType::ServerStreaming,
            RpcType::BidiStream => CallType::BidiStreaming,
        };
        Some(call_type)
    }
}

/// Counts the calls of the methods that the services know, as Go's
/// interceptors of go-grpc-prometheus do.
pub(super) struct GoMetrics;

pub(super) struct MetricsSpan(Option<Rc<MethodMetrics>>);

impl CallObserver for GoMetrics {
    type Span = MetricsSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> MetricsSpan {
        let metrics = call.call_type().map(|call_type| {
            let metrics = grpcmetrics::method_metrics(false, rpc_type(call_type), call.method());
            metrics.started();
            metrics
        });
        MetricsSpan(metrics)
    }
}

impl CallSpan for MetricsSpan {
    fn on_message_received(&self) {
        if let Some(metrics) = &self.0 {
            metrics.received();
        }
    }

    fn on_message_sent(&self) {
        if let Some(metrics) = &self.0 {
            metrics.sent();
        }
    }

    fn on_end(self, status: &grpc_compio::Status, _: Duration) {
        if let Some(metrics) = &self.0 {
            metrics.handled_with(code_of(status.code() as u32));
        }
    }
}

fn rpc_type(call_type: CallType) -> RpcType {
    match call_type {
        CallType::ClientStreaming => RpcType::ClientStream,
        CallType::ServerStreaming => RpcType::ServerStream,
        CallType::BidiStreaming => RpcType::BidiStream,
        _ => RpcType::Unary,
    }
}
