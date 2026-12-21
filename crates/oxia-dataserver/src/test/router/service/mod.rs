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

//! The routers serve their calls through their gRPC servers, from
//! grpc-compio's client, to
//! fake shards, on the same core and on others.

mod fixtures;
mod public_router;
mod refusals;
mod router_call;

pub(crate) use self::fixtures::{
    Answer, Client, FakeShard, Response, Sending, Task, answer, client_of, drop_call, expected,
    serving, serving_and_closing, start,
};
pub(in crate::router) use self::fixtures::{
    Core, connect, framed, now_and_then, on_two_threads, pause, server_on, simulate, spawn_all,
    start_open,
};
