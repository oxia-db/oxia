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
use std::time::Duration;

use super::*;

const CATCH_UP: Duration = Duration::from_secs(10);

#[test]
fn test_wait_caught_up_fails_without_a_leader() {
    crate::test("test_wait_caught_up_fails_without_a_leader", |_| async {
        let cluster = Cluster::new(3, NonZeroUsize::new(1).unwrap());
        let coordinator = Coordinator::new(&cluster);
        let failures = wait_caught_up(&cluster, &coordinator, CATCH_UP).await;
        assert_eq!(failures, Err(vec!["no leader is elected".to_owned()]));
    });
}

#[test]
fn test_checks_fail_once_the_leader_is_gone() {
    crate::test("test_checks_fail_once_the_leader_is_gone", |_| async {
        let cluster = Cluster::new(3, NonZeroUsize::new(1).unwrap());
        for i in 0..cluster.len() {
            cluster.start(i).await.unwrap();
        }
        let coordinator = Coordinator::new(&cluster);
        let client = Client::new(&cluster);
        let leader = coordinator.elect_and_add_followers().await;
        let mut history = History::new();
        let written = client.write(leader, "k", b"v").await;
        history.record("k", b"v", &written);
        cluster.kill(leader);

        let failures = wait_caught_up(&cluster, &coordinator, CATCH_UP)
            .await
            .unwrap_err();
        assert!(failures[0].contains("doesn't lead term"), "{failures:?}");
        let failures = check_history(&client, &history, leader).await;
        assert!(
            failures[0].starts_with("the final read of \"k\" fails"),
            "{failures:?}"
        );
    });
}

#[test]
fn test_check_history_fails_without_an_acknowledged_put() {
    crate::test(
        "test_check_history_fails_without_an_acknowledged_put",
        |_| async {
            let cluster = Cluster::new(3, NonZeroUsize::new(1).unwrap());
            let client = Client::new(&cluster);
            let failures = check_history(&client, &History::new(), 0).await;
            assert_eq!(failures.len(), 1);
            assert!(
                failures[0].starts_with("no put was acknowledged"),
                "{failures:?}"
            );
        },
    );
}
