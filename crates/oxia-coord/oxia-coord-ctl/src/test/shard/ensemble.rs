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

use super::*;
use crate::shard::tests::fixtures::server;

#[test]
fn test_match_data_server_matches_by_name() {
    let moved = DataServerIdentity {
        public: "s1-new:9091".to_owned(),
        internal: "s1-new:8191".to_owned(),
        ..server("s1")
    };
    assert!(is_same(&server("s1"), &moved));
    assert!(!is_same(&server("s1"), &server("s2")));
}
