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
//! sends it every call, as the services' router checks the method itself.

use std::rc::Rc;

use grpc_compio::server::Call as CompioCall;
use grpc_compio::service::CallType;
use http::Request;
use oxia_error::Status;
use oxia_rt::Instant;

use super::{Call, Requests, Responses, Service};
use crate::grpc::MAX_GRPC_FRAME_SIZE;

/// A [`Service`] as grpc-compio's catch-all service.
pub(super) struct Adapter<S>(pub(super) Rc<S>);

impl<S: Service> grpc_compio::server::Service for Adapter<S> {
    async fn call(&self, mut call: CompioCall) -> Status {
        let uri = call.uri().clone();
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
        requests.set_max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
        let call = Call {
            head,
            peer,
            deadline,
            requests: Requests { inner: requests },
            responses: Responses { inner: responses },
        };
        self.0.call(call).await
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        self.0.call_type(method)
    }
}
