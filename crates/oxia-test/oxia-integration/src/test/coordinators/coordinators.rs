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

use std::time::Instant;

use crate::{Workload, is_steady};

use super::*;

const LIMIT: Duration = Duration::from_secs(60);

/// The harness as the scenarios use it, without a fault: the coordinator makes the namespace, the clients write to
/// it, and the checks find nothing.
#[test]
fn test_coordinators_make_a_cluster_that_takes_writes() {
    crate::scenario(
        "test_coordinators_make_a_cluster_that_takes_writes",
        || async {
            let cluster = Cluster::new(3, NonZeroUsize::MIN);
            cluster.start_all().await.unwrap();
            let coordinators = Coordinators::new(&cluster, 1).await;
            coordinators
                .configure(|config| config.namespaces.push(namespace("default", 2, 3)))
                .await;
            coordinators.start_all().await;
            assert_eq!(coordinators.wait_leader(0, LIMIT).await, Ok(0));
            let workload = Workload::new(&cluster, "default", 4);
            let mut failures = Vec::new();
            failures.extend(workload.during(workload.wait_for_puts(LIMIT)).await.err());
            let steady = coordinators.wait_status(LIMIT, "a leader of each shard", is_steady);
            failures.extend(steady.await.err());
            failures.extend(
                coordinators
                    .wait_settled(LIMIT)
                    .await
                    .err()
                    .into_iter()
                    .flatten(),
            );
            failures.extend(coordinators.check());
            failures.extend(workload.check().await);
            assert!(workload.acked() > 0);
            coordinators.close(0).await;
            failures.extend(coordinators.verify(&workload, LIMIT).await);
            failures
        },
    );
}

#[test]
fn test_coordinators_that_do_not_run_do_not_lead() {
    crate::test("test_coordinators_that_do_not_run_do_not_lead", || async {
        let cluster = Cluster::new(1, NonZeroUsize::MIN);
        let coordinators = Coordinators::new(&cluster, 2).await;
        let leader = coordinators.wait_leader(0, LIMIT).await;
        assert_eq!(leader.unwrap_err(), "no coordinator takes over within 60s");
        let stored = coordinators.wait_status(LIMIT, "a status", |_| true);
        assert_eq!(stored.await.unwrap_err(), "a status: not within 60s");
        coordinators.close_all().await;
        assert_eq!(
            format!("{coordinators:?}"),
            "Coordinators { running: [false, false], leader: None, .. }"
        );
    });
}

/// One that is cut off leads until its lease expires, after 15 s, and leads on if it is back before. Nothing takes the
/// lease of the next one.
#[test]
fn test_lease_of_a_coordinator_that_is_cut_off_expires() {
    crate::test(
        "test_lease_of_a_coordinator_that_is_cut_off_expires",
        || async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            let coordinators = Coordinators::new(&cluster, 2).await;
            coordinators.start_all().await;
            let leader = coordinators.wait_leader(0, LIMIT).await.unwrap();
            let other = 1 - leader;
            coordinators.cut_off(leader);
            oxia_rt::sleep(Duration::from_secs(10)).await;
            coordinators.reconnect(leader);
            // Those that don't lead have nothing to lose
            for lose in [Coordinators::cut_off, Coordinators::mislead] {
                lose(&coordinators, other);
                coordinators.reconnect(other);
            }
            coordinators.wait_leader(1, LIMIT).await.unwrap_err();
            assert_eq!(coordinators.leader(), Some(leader));

            let cut_off = Instant::now();
            coordinators.cut_off(leader);
            assert_eq!(coordinators.wait_leader(1, LIMIT).await, Ok(other));
            assert_eq!(cut_off.elapsed().as_secs(), LEASE.as_secs());
            coordinators.reconnect(leader);

            // It is misled before its lease expires, which it doesn't have any more by then
            coordinators.cut_off(other);
            coordinators.mislead(other);
            assert_eq!(coordinators.wait_leader(2, LIMIT).await, Ok(leader));
            coordinators.wait_leader(3, LIMIT).await.unwrap_err();
            assert_eq!(coordinators.leader(), Some(leader));
        },
    );
}

/// Nobody leads in its place before its lease expires, but within the time of one.
#[test]
fn test_coordinator_that_dies_leads_until_its_lease_expires() {
    crate::test(
        "test_coordinator_that_dies_leads_until_its_lease_expires",
        || async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            let coordinators = Coordinators::new(&cluster, 2).await;
            coordinators.start_all().await;
            let leader = coordinators.wait_leader(0, LIMIT).await.unwrap();
            let died = Instant::now();
            coordinators.kill(leader);
            assert_eq!(coordinators.leader(), Some(leader));
            let next = coordinators.wait_leader(1, LIMIT).await;
            assert_eq!(next, Ok(1 - leader));
            assert!(died.elapsed() < LEASE + Duration::from_secs(1));
            // One that closes gives it up at once
            coordinators.start(leader).await;
            coordinators.close(1 - leader).await;
            let next = coordinators.wait_leader(2, Duration::from_secs(1)).await;
            assert_eq!(next, Ok(leader));
        },
    );
}
