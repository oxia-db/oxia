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

use grpc_compio::routing::{Lookup, Placement, RouteKey};

use super::NoKeys;

/// The placement that a crossing end needs to route at all: its router never
/// names a key, and a key it were asked about would run where it arrived.
#[test]
fn test_no_keys_runs_every_key_where_it_arrived() {
    assert!(matches!(NoKeys.lookup(RouteKey::from(7)), Lookup::Here));
}
