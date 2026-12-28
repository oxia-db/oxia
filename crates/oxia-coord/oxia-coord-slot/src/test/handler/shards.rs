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

use std::rc::Rc;

use oxia_async::CancellationToken;
use oxia_coord_ctl::cluster::ClusterPeriods;
use oxia_coord_ctl::rpc::tests::{FakeDataServers, get_status_response};
use oxia_coord_metadata::{MemoryProvider, Metadata};
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, HashRange, NamespaceStatus, ShardMetadata, ShardStatus,
};
use oxia_proto::replication::ServingStatus;

use super::*;
use crate::tests::fixtures::{Fixture, NAME, boot, data_server, data_servers, namespace, serve};

/// The configuration and the status of a cluster with the shard 1 of the namespace `ns-1`.
fn cluster() -> (ClusterConfiguration, ClusterStatus) {
    let config = ClusterConfiguration {
        namespaces: vec![namespace("ns-1", 1, 1)],
        ..data_servers(1)
    };
    let server = data_server(Some("server-1"), 1);
    let shard = ShardMetadata {
        status: ShardStatus::SteadyState.into(),
        term: 1,
        leader: server.clone().into(),
        ensemble: vec![server],
        ensemble_caught_up: true,
        int32_hash_range: HashRange {
            max: 1000,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    };
    let shards = NamespaceStatus {
        replication_factor: 1,
        shards: [(1, shard)].into(),
        ..Default::default()
    };
    let status = ClusterStatus {
        namespaces: [("ns-1".to_owned(), shards)].into(),
        shard_id_generator: 2,
        ..Default::default()
    };
    (config, status)
}

fn request(namespace: &str, shard: i64, split_point: Option<u32>) -> SplitShardRequest {
    SplitShardRequest {
        namespace: namespace.to_owned(),
        shard,
        split_point,
        ..Default::default()
    }
}

/// Go's TestManagementServerSplitShardReturnsRuntimeError too: Go's errors have no code of their own.
#[compio::test]
async fn test_management_server_split_shard() {
    let (config, status) = cluster();
    let fixture = Fixture::with(config, status).await;
    let leader = fixture.lead().await;
    for (request, expected) in [
        (request("ns-2", 1, None), "namespace \"ns-2\" not found"),
        (
            request("ns-1", 7, None),
            "shard 7 of namespace \"ns-1\" not found",
        ),
    ] {
        let split = leader.call::<SplitShardResponse>("SplitShard", &request);
        let error = split.await.unwrap_err();
        assert_eq!(error.code(), Code::Unknown);
        assert_eq!(error.message(), expected);
    }
    leader.close().await.unwrap();
}

/// The shard is split after the hash that is asked for. Its data server, which leads it, then answers nothing.
#[compio::test]
async fn test_management_server_split_shard_at_a_hash() {
    let (config, status) = cluster();
    let fixture = Fixture::with(config, status).await;
    let store = fixture.store.clone();
    let leader = boot(fixture.config(), |ctx, config| {
        serve(
            ctx,
            config,
            move |_, config| Ok(MemoryProvider::new(&store, &config.name)),
            |_| {
                let servers = FakeDataServers::default();
                let server = servers.get(&data_server(Some("server-1"), 1));
                let status = get_status_response(1, ServingStatus::LEADER, 0, 0);
                server.get_status.answer(Ok(status));
                servers
            },
        )
    })
    .await;
    leader.wait_until_it_leads().await;
    let split = request("ns-1", 1, Some(100));
    let children: SplitShardResponse = leader.call("SplitShard", &split).await.unwrap();
    assert_eq!(
        (children.left_child_shard, children.right_child_shard),
        (2, 3)
    );
    let stored: ClusterStatus = fixture.stored().await;
    assert_eq!(
        stored.namespaces["ns-1"].shards[&2].int32_hash_range.max,
        100
    );

    let again = leader.call::<SplitShardResponse>("SplitShard", &split);
    let error = again.await.unwrap_err();
    assert_eq!(error.message(), "shard 1 already has an active split");
    leader.close().await.unwrap();
}

/// A split that comes as the coordinator stops to lead is for the one that leads next.
#[compio::test]
async fn test_management_server_split_shard_of_a_cluster_that_closes() {
    let (config, status) = cluster();
    let fixture = Fixture::with(config, status).await;
    let provider = MemoryProvider::new(&fixture.store, NAME);
    let metadata = Metadata::new(CancellationToken::new(), provider, NAME);
    metadata.become_leader().await.unwrap();
    let cluster = Cluster::new(
        CancellationToken::new(),
        ClusterPeriods::default(),
        Rc::clone(&metadata),
        Rc::new(FakeDataServers::default()),
    );
    cluster.close().await;
    let refused = split(&cluster, &request("ns-1", 1, None)).await;
    let error = ProtocolError::from_status(&refused.unwrap_err());
    assert_eq!(error, Some(ProtocolError::NotInitialized));
    metadata.close().await;
}
