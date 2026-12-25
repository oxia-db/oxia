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

// Not on MSVC, which jemalloc doesn't support, and so its counter neither
#![cfg(not(target_env = "msvc"))]

use http::HeaderMap;
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::service::authority::tests::{AUTHORITY, assignments_allowing};

/// The checks of the calls that go on allocate nothing.
#[test]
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
