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

//! The data servers that the tests of the coordinator script, as `rpctest` is in Go, and the tests of
//! the scripts.

mod assignments;
mod data_server;
mod data_servers;
mod health;
mod queue;
#[cfg(test)]
mod scripts;

pub use self::assignments::{FakeAssignments, FakeAssignmentsStream};
pub use self::data_server::{FakeCalls, FakeDataServer, get_status_response, new_term_response};
pub use self::data_servers::FakeDataServers;
pub use self::health::{FakeHealth, FakeHealthWatch};
