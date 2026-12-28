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

//! What the coordinator answers while it doesn't lead.

use oxia_error::{Code, ProtocolError, Status, coordinator_leader};
use oxia_metadata::{MemoryProvider, MetadataProvider};
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, Coordinator, ListNamespacesResponse,
};

use crate::tests::fixtures::{Fixture, NAME, coordinator};

/// The calls of the admin service.
const METHODS: [&str; 12] = [
    "ListDataServers",
    "GetDataServer",
    "CreateDataServer",
    "PatchDataServer",
    "DeleteDataServer",
    "DrainedDataServer",
    "ListNamespaces",
    "CreateNamespace",
    "PatchNamespace",
    "DeleteNamespace",
    "GetNamespace",
    "SplitShard",
];

/// Whatever the request, here an empty one, which the leader may refuse.
#[compio::test]
async fn test_management_server_redirects_requests_to_coordinator_leader() {
    let coordinators = vec![coordinator(NAME), coordinator("coordinator-1")];
    let fixture = with_coordinators(coordinators).await;
    let leader = MemoryProvider::new(&fixture.store, "coordinator-1");
    leader.become_leader().await.unwrap();
    let standby = fixture.boot().await;

    for method in METHODS {
        let refusal = standby.call(method, &ClusterStatus::default()).await;
        let refusal: Result<ListNamespacesResponse, Status> = refusal;
        let refusal = refusal.unwrap_err();
        assert_eq!(refusal.code(), Code::Aborted, "{method}");
        let error = ProtocolError::from_status(&refusal);
        assert_eq!(error, Some(ProtocolError::NodeIsNotLeader), "{method}");
        let hint = coordinator_leader(&refusal);
        let expected = "coordinator-1.example.com:6651";
        assert_eq!(hint.as_deref(), Some(expected), "{method}");
    }
    standby.close().await.unwrap();
}

/// Go's `TestManagementServerReturnsUnavailableWithoutLeader` too: a leader that the configuration doesn't
/// have is as none.
#[compio::test]
async fn test_management_server_redirect_error() {
    let without_address = Coordinator {
        name: "coordinator-1".to_owned(),
        ..Default::default()
    };
    for (coordinators, expected) in [
        (vec![], ProtocolError::NotInitialized),
        (vec![coordinator(NAME)], ProtocolError::NotInitialized),
        // The leader is known, but not where to redirect to
        (vec![without_address], ProtocolError::NodeIsNotLeader),
    ] {
        let fixture = with_coordinators(coordinators).await;
        let leader = MemoryProvider::new(&fixture.store, "coordinator-1");
        leader.become_leader().await.unwrap();
        let standby = fixture.boot().await;

        let refusal = standby.refusal().await.unwrap();
        assert_eq!(ProtocolError::from_status(&refusal), Some(expected));
        assert_eq!(coordinator_leader(&refusal), None);
        standby.close().await.unwrap();
    }
}

/// Go's `TestManagementServerServesAfterShardSplitterReady` too: every call reaches the leader, which can't
/// split a shard yet.
#[compio::test]
async fn test_management_server_serves_once_it_leads() {
    let fixture = with_coordinators(vec![]).await;
    let leader = fixture.lead().await;
    let request = ClusterStatus::default();
    let listed: ListNamespacesResponse = leader.call("ListNamespaces", &request).await.unwrap();
    assert!(listed.namespaces.is_empty());

    let refusal = leader.call::<ListNamespacesResponse>("SplitShard", &request);
    assert_eq!(refusal.await.unwrap_err().code(), Code::Unimplemented);
    leader.close().await.unwrap();
}

async fn with_coordinators(coordinators: Vec<Coordinator>) -> Fixture {
    let fixture = Fixture::new();
    let config = ClusterConfiguration {
        coordinators,
        ..Default::default()
    };
    fixture.put(&config).await;
    fixture
}
