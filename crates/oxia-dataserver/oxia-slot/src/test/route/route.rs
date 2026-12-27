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

use std::collections::BTreeSet;

use super::*;

/// Each method of the coordinator's service in the proto has its shard in the table, or is one that
/// the ctl slot serves: one that is added there needs one of the two.
#[test]
fn test_methods_of_the_coordinator_are_for_a_shard_or_the_server() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../common/proto");
    let files = protox::compile(["replication.proto"], [dir]).unwrap();
    let mut services = files.file.iter().flat_map(|file| &file.service);
    let service = services.find(|service| service.name() == "OxiaCoordination");
    let methods = service.unwrap().method.iter().map(|method| method.name());
    let for_the_server = methods
        .filter(|name| find_method(&format!("/{COORDINATION}/{name}")).is_none())
        .collect::<BTreeSet<_>>();
    let served = ["GetInfo", "Handshake", "PushShardAssignments"];
    assert_eq!(for_the_server, BTreeSet::from(served));
}
