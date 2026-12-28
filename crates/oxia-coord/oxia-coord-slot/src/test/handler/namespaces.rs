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

use oxia_proto::io::oxia::proto::v1::{NamespaceStatus, ShardMetadata, ShardStatus};

use super::*;
use crate::tests::fixtures::namespace;

#[test]
fn test_management_server_view_of_a_namespace() {
    let shard = ShardMetadata {
        status: ShardStatus::Election.into(),
        ..Default::default()
    };
    let shards = NamespaceStatus {
        replication_factor: 3,
        shards: [(0, shard.clone()), (1, shard)].into(),
        ..Default::default()
    };
    let status = ClusterStatus {
        namespaces: [("ns-1".to_owned(), shards.clone())].into(),
        ..Default::default()
    };

    let with_shards = view(&namespace("ns-1", 4, 3), &status);
    assert_eq!(*with_shards.namespace, namespace("ns-1", 4, 3));
    assert_eq!(*with_shards.namespace_status, shards);
    let new = view(&namespace("ns-2", 2, 1), &status);
    assert_eq!(*new.namespace, namespace("ns-2", 2, 1));
    assert_eq!(*new.namespace_status, NamespaceStatus::default());
}
