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
