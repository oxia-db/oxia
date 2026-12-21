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

use std::time::Duration;

use grpc_compio::server::Call;
use grpc_compio::service::{Layer, Next};
use grpc_compio::{Code, Status, rt};

use super::client::BreaksResponses;
use super::config::{self, GrpcFaults, NO_FAULTS};

/// How long a stalled call waits when its deadline, or its client, doesn't end
/// it first.
const STALL: Duration = Duration::from_secs(60);

/// The faults of the calls that a server serves ([module docs](super)): it
/// stalls a call, delays it before its handler, and loses a response that the
/// handler made, so the call fails after the server did what it asked.
#[derive(Clone, Copy, Debug, Default)]
pub struct ServerFaults;

impl Layer for ServerFaults {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        let exempt = call.headers().contains_key(NO_FAULTS);
        let Some((faults, rate)) = GrpcFaults::for_call(call.path(), exempt) else {
            return next.run(call).await;
        };
        let per_ten_thousand = rate * 10;
        if config::chance(per_ten_thousand / 2) {
            // The call's deadline, or its client's reset, ends it first
            rt::sleep(STALL).await;
            return Status::new(Code::Unavailable, "injected fault: the call stalled");
        }
        if config::chance(per_ten_thousand) {
            rt::sleep(faults.delay()).await;
        }
        call.hook(BreaksResponses::new(
            per_ten_thousand,
            "the response was lost",
        ));
        next.run(call).await
    }
}
