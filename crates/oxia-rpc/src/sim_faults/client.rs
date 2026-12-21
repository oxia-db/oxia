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

use std::cell::Cell;

use grpc_compio::client::ClientStream;
use grpc_compio::service::{CallHook, ClientLayer, ClientNext};
use grpc_compio::{Request, Status};
use grpc_compio_fault::{
    AbortSource, DelaySource, Denominator, FaultAbort, FaultConfig, FaultDelay, FaultInjector,
    FractionalPercent,
};

use super::config::{self, GrpcFaults, NO_FAULTS};

/// The faults of the calls that a channel makes ([module docs](super)): it
/// delays a call or aborts it before it opens, with grpc-compio-fault's
/// injector, and resets a stream between two of its responses.
#[derive(Clone, Copy, Debug, Default)]
pub struct ClientFaults;

impl ClientLayer for ClientFaults {
    async fn call(
        &self,
        path: &str,
        mut request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        let exempt = request.metadata().get(NO_FAULTS).is_some();
        let Some((faults, rate)) = GrpcFaults::for_call(path, exempt) else {
            return next.run(path, request).await;
        };
        let per_ten_thousand = rate * 10;
        let share = FractionalPercent::new(per_ten_thousand, Denominator::TenThousand);
        let fault = FaultConfig::new()
            .delay(FaultDelay::new(DelaySource::Fixed(faults.delay()), share))
            .abort(FaultAbort::new(
                AbortSource::Grpc(config::abort_code()),
                share,
            ));
        // Its fault ends with the call: no limit of active faults to keep
        drop(FaultInjector::new(fault).apply(&mut request).await?);
        let stream = next.run(path, request).await?;
        stream.hook(BreaksResponses::new(
            per_ten_thousand,
            "the stream was reset",
        ));
        Ok(stream)
    }
}

/// Fails a call at one of its responses, in place of the response: with chance
/// `first` / 10,000 at the first, and a tenth of that at each later one, as a
/// stream that is reset or a response that is lost does.
pub(super) struct BreaksResponses {
    first: u32,
    what: &'static str,
    responses: Cell<u32>,
}

impl BreaksResponses {
    pub(super) fn new(first: u32, what: &'static str) -> Self {
        BreaksResponses {
            first,
            what,
            responses: Cell::new(0),
        }
    }
}

impl CallHook for BreaksResponses {
    fn on_response(&self, message: bytes::Bytes) -> Result<bytes::Bytes, Status> {
        let n = self.responses.replace(self.responses.get() + 1);
        let chance = if n == 0 { self.first } else { self.first / 10 };
        if config::chance(chance) {
            let message = format!("injected fault: {}", self.what);
            return Err(Status::new(config::break_code(), message));
        }
        Ok(message)
    }
}
