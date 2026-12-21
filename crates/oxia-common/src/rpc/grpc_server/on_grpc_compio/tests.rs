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

use grpc_compio::server::Service as _;

use super::*;
use crate::rpc::grpc::{Code, Status};

/// A service whose methods all stream as `RpcType`.
struct Typed(RpcType);

impl Service for Typed {
    async fn call(&self, _: Call) -> Status {
        Status::new(Code::Unimplemented, "")
    }

    fn rpc_type(&self, _: &str) -> Option<RpcType> {
        Some(self.0)
    }
}

/// Each kind of method is grpc-compio's kind of call, which the metrics
/// count as the same kind again.
#[test]
fn test_adapter_call_type_matches_the_rpc_type() {
    let kinds = [
        (RpcType::Unary, CallType::Unary),
        (RpcType::ClientStream, CallType::ClientStreaming),
        (RpcType::ServerStream, CallType::ServerStreaming),
        (RpcType::BidiStream, CallType::BidiStreaming),
    ];
    for (rpc, call) in kinds {
        let adapter = Adapter(Rc::new(Typed(rpc)));

        assert_eq!(adapter.call_type("/oxia/Method"), Some(call), "{rpc:?}");
        assert_eq!(rpc_type(call), rpc, "{call:?}");
    }
}
