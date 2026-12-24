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

#[cfg(not(target_env = "msvc"))]
use http::HeaderMap;
#[cfg(not(target_env = "msvc"))]
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;

/// The authority that the assignments of the test allow.
#[cfg(not(target_env = "msvc"))]
const AUTHORITY: &str = "expected-host:6648";

/// The checks of the calls that go on allocate nothing.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_checks_allocate_nothing() {
    let assignments = assignments_allowing(&[AUTHORITY]);
    let mut headers = HeaderMap::new();
    headers.insert("instance-id", "cluster-a".parse().unwrap());
    let path = "/replication.OxiaLogReplication/Replicate";
    let (service, method) = split_path(path);

    let (allocated, checked) = allocated_bytes(|| {
        authority::check(&assignments, Some(AUTHORITY))
            .and_then(|()| instance_id::check(service, method, Some("cluster-a"), &headers))
    });

    checked.unwrap();
    assert_eq!(allocated, 0);
}

/// The assignments of a slot, which allow `authorities`.
#[cfg(not(target_env = "msvc"))]
fn assignments_allowing(authorities: &[&str]) -> ShardAssignmentsDispatcher {
    let message = ShardAssignments {
        allowed_authorities: authorities.iter().map(|a| a.as_bytes().to_vec()).collect(),
        ..Default::default()
    };
    let assignments = ShardAssignmentsDispatcher::new();
    assignments.update(Rc::new(message.into()));
    assignments
}
