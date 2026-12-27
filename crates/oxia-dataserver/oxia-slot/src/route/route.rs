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

//! The services whose calls have a route.

use super::nasty_method::find_method;

/// The service of the coordinator, for the shards and for the whole server.
pub(super) const COORDINATION: &str = "replication.OxiaCoordination";

#[cfg(test)]
#[path = "../test/route/route.rs"]
mod tests;
