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

use std::num::NonZeroUsize;

use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{Int32HashRange, NamespaceShardsAssignment};

use super::*;
use crate::Coordinator;

const LIMIT: Duration = Duration::from_secs(60);

/// Tells every data server that runs who leads each of `shards`, which share the hashes evenly, as the coordinator of
/// a cluster does.
async fn assign(cluster: &Cluster, shards: &[Coordinator<'_>]) {
    let start = |n: u64| (n << 32) / shards.len() as u64;
    let assignments = shards.iter().zip(0..).map(|(shard, n)| {
        let range = Int32HashRange {
            min_hash_inclusive: start(n) as u32,
            max_hash_inclusive: (start(n + 1) - 1) as u32,
            ..Int32HashRange::default()
        };
        let leader = shard.leader().expect("it is elected");
        ShardAssignment {
            shard: shard.shard(),
            leader: cluster.public_address(leader).into_bytes(),
            shard_boundaries: Some(range.into()),
            ..ShardAssignment::default()
        }
    });
    let namespace = NamespaceShardsAssignment {
        assignments: assignments.collect(),
        ..NamespaceShardsAssignment::default()
    };
    let servers = 0..cluster.len();
    let assignments = ShardAssignments {
        namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
            .into_iter()
            .collect(),
        allowed_authorities: servers
            .clone()
            .map(|i| cluster.public_address(i).into_bytes())
            .collect(),
        ..ShardAssignments::default()
    };
    for i in servers.filter(|i| cluster.is_running(*i)) {
        let calls = &shards[0].calls;
        let pushed = calls.call(i, "PushShardAssignments", &assignments);
        pushed.await.unwrap();
    }
}

/// Each put goes to the leader of the shard that its key belongs to. Once a data server dies, the clients find the next
/// leaders by what the others tell, and nothing that was acknowledged is lost.
#[test]
fn test_workload_finds_the_leaders_of_the_shards() {
    crate::scenario("test_workload_finds_the_leaders_of_the_shards", || async {
        let cluster = Cluster::new(3, NonZeroUsize::MIN);
        cluster.start_all().await.unwrap();
        let shards = [0, 1].map(|shard| Coordinator::of_shard(&cluster, shard));
        for shard in &shards {
            shard.elect().await.unwrap();
        }
        assign(&cluster, &shards).await;
        let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, 4);
        let death = async {
            workload.wait_for_puts(LIMIT).await?;
            let leader = shards[0].leader().expect("it is elected");
            cluster.kill(leader);
            for shard in &shards {
                assert_ne!(shard.elect().await.unwrap(), leader);
            }
            assign(&cluster, &shards).await;
            workload.wait_for_puts(LIMIT).await
        };
        let mut failures = Vec::new();
        failures.extend(workload.during(death).await.err());
        failures.extend(workload.check().await);
        // Two of each key, one before and one after
        assert!(workload.acked() >= 8, "{workload:?}");
        failures
    });
}

/// The puts and the last reads that find no leader are failures, and so is a workload that wrote nothing.
#[test]
fn test_workload_reports_what_nobody_answers() {
    crate::test("test_workload_reports_what_nobody_answers", || async {
        let cluster = Cluster::new(1, NonZeroUsize::MIN);
        cluster.start(0).await.unwrap();
        let shards = [Coordinator::new(&cluster)];
        // The assignments that it pushes don't say which hashes the shard has
        shards[0].elect().await.unwrap();
        let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, 1);
        let puts = workload.during(workload.wait_for_puts(Duration::from_secs(10)));
        let failure = "the puts of [\"key-0-0\"] still fail after 10s";
        assert_eq!(puts.await, Err(failure.to_owned()));
        let failures = workload.check().await;
        assert_eq!(failures.len(), 2, "{failures:?}");
        assert!(failures[0].starts_with("the final read of \"key-0-0\" fails with "));
        assert!(failures[0].contains("no leader"), "{failures:?}");
        assert_eq!(failures[1], "no put of \"default\" was acknowledged");
        assert_eq!(
            format!("{workload:?}"),
            "Workload { namespace: \"default\", acked: 0, .. }"
        );

        assign(&cluster, &shards).await;
        let puts = workload.during(workload.wait_for_puts(LIMIT));
        assert_eq!(puts.await, Ok(()));
        cluster.kill(0);
        let failures = workload.check().await;
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(!failures[0].contains("no leader"), "{failures:?}");
    });
}
