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

use oxia_proto::io::oxia::proto::v1::{DataServerState, ShardMetadata, ShardStatus};
use oxia_proto::replication::Feature;

use super::*;
use crate::cluster::tests::fixtures::{
    Fixture, config, eventually, namespace, shard, status, with_data_servers,
};

/// The data servers are found, with their features, while the controllers of many shards start.
#[compio::test]
async fn test_runtime_new_discovers_features_while_starting_shard_controllers() {
    let names = ["s1", "s2", "s3"];
    let shards = (0..64).map(|id| (id, shard(&names))).collect::<Vec<_>>();
    let fixture = Fixture::serving(
        &names,
        config(&names, &[namespace("default", 64, 3)]),
        status(&[("default", &shards)]),
    )
    .await;
    for name in names {
        fixture
            .server(name)
            .set_features(&[Feature::FEATURE_DB_CHECKSUM]);
    }
    let leader = fixture.lead().await;
    eventually(|| leader.are_available(&names)).await;
    assert_eq!(leader.shard_ids().len(), 64);
    for (name, status) in leader.data_server_statuses() {
        assert_eq!(
            status.state,
            DataServerState::DATA_SERVER_STATE_RUNNING,
            "{name}"
        );
        assert_eq!(status.supported_features, [Feature::FEATURE_DB_CHECKSUM]);
    }
    leader.close().await;
}

const RUNNING: DataServerState = DataServerState::DATA_SERVER_STATE_RUNNING;
const DRAINED: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINED;

/// Go's TestRuntimeNewFailsWithoutInstanceID and TestRuntimeNewFailsWithoutMetadata, whose process ends:
/// here, the controllers start once the status can be read.
#[compio::test]
async fn test_new_starts_once_the_status_can_be_read() {
    let status = with_data_servers(status(&[]), &[("gone", RUNNING)]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let metadata = fixture.standby("coordinator-0").await;
    metadata.become_leader().await.unwrap();
    // A store that fails leaves no snapshot of the status
    fixture.faults.status_stores.set(1);
    metadata.allocate_shard_ids(1).await.unwrap_err();
    fixture.faults.status_loads.set(3);
    let leader = fixture.start(metadata);
    assert!(leader.states().is_empty());
    eventually(|| leader.are_available(&["s1"])).await;
    assert_eq!(fixture.server("s1").instance_ids()[0], b"instance");
    // That of a data server that left meanwhile too, or it would never drain
    fixture
        .wait_for(|status| status.data_servers["gone"].state == DRAINED)
        .await;
    leader.close().await;
}

/// A cluster that closes before it could read the status starts nothing.
#[compio::test]
async fn test_close_before_the_controllers_start() {
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    let leader = fixture.lead().await;
    let debug = format!("{:?}", **leader);
    assert!(debug.starts_with("Cluster"), "{debug}");
    leader.close().await;
    assert_eq!(fixture.server("s1").handshakes(), 0);
}

/// The clients use the leaders of the cluster until the last call: a close ends all at once, also in the middle
/// of an election that waits for its data servers.
#[compio::test]
async fn test_close_ends_the_elections_that_wait() {
    let names = ["s1", "s2", "s3"];
    let without_leader = ShardMetadata {
        status: ShardStatus::Election.into(),
        leader: None.into(),
        ..shard(&names)
    };
    let fixture = Fixture::new(
        config(&names, &[namespace("default", 1, 3)]),
        status(&[("default", &[(0, without_leader)])]),
    )
    .await;
    let leader = fixture.lead().await;
    for name in names {
        fixture.server(name).new_term.request().await;
    }
    leader.close().await;
    let calls = fixture.server("s1").calls().len();
    oxia_rt::sleep(Duration::from_millis(50)).await;
    assert_eq!(fixture.server("s1").calls().len(), calls);
    // The next leader goes on from what is stored
    for name in names {
        fixture.serve(name);
    }
    let leader = fixture.lead().await;
    let is_elected = |shard: &ShardMetadata| shard.status == ShardStatus::SteadyState;
    fixture
        .wait_for(|status| is_elected(&status.namespaces["default"].shards[&0]))
        .await;
    leader.close().await;
}

#[test]
fn test_cluster_periods_default() {
    let periods = ClusterPeriods::default();
    assert_eq!(periods.retry, Duration::from_secs(1));
    assert_eq!(periods.health_check, HealthCheckPolicy::default());
    assert_eq!(periods.shard.retry, Duration::from_secs(1));
}

/// Whatever the cluster does as it closes, nothing of it is left: such as a shard whose namespace was just stored,
/// and whose controller starts at that moment.
#[compio::test]
async fn test_close_at_any_moment() {
    for turns in 0..80 {
        let configuration = config(&["s1", "s2"], &[namespace("default", 2, 1)]);
        let status = with_data_servers(status(&[]), &[("gone", RUNNING)]);
        let fixture = Fixture::serving(&["s1", "s2"], configuration, status).await;
        let leader = fixture.lead().await;
        // A task takes its turns among those of the cluster, where a test only gets one once all of them wait
        let closed = oxia_rt::spawn(async move {
            for _ in 0..turns {
                oxia_rt::yield_now().await;
            }
            // It checks what is left
            leader.close().await;
        });
        closed.await.unwrap();
    }
}
