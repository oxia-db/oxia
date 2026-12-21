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

use std::io;
use std::rc::Rc;

use crate::rpc::auth::GrpcAuthenticationDelegator;
use crate::rpc::grpc::Status;
use crate::rpc::grpc_server::{Call, Service};
use crate::rpc::grpcmetrics::RpcType;

/// A service whose calls are checked by an interceptor of the authentication
/// first, as grpc-go chains Go's.
pub(super) struct Authenticated<S> {
    pub(super) delegator: GrpcAuthenticationDelegator,
    pub(super) service: Rc<S>,
}

impl<S: Service> Service for Authenticated<S> {
    async fn call(&self, call: Call) -> Status {
        let intercepted = self.delegator.intercept(call.metadata(), call.peer());
        if let Err(status) = intercepted.await {
            return status;
        }
        self.service.call(call).await
    }

    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        self.service.rpc_type(method)
    }
}

/// Whether an accept that failed is worth retrying: on the errors that Go's
/// runtime retries itself, `EINTR`, `EAGAIN` and `ECONNABORTED`, though Go
/// retries them at once, and on those that grpc-go retries, which Go 1.27
/// calls temporary: `ECONNRESET`, `EMFILE`, `ENFILE` and `ETIMEDOUT`.
/// `EWOULDBLOCK` is `EAGAIN` on Linux and macOS.
pub(crate) fn is_temporary(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(
            libc::EINTR
                | libc::EAGAIN
                | libc::ECONNABORTED
                | libc::ECONNRESET
                | libc::EMFILE
                | libc::ENFILE
                | libc::ETIMEDOUT
        )
    )
}
