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

use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use super::*;
use crate::coordinators::{Method, Step, namespace};
use crate::{Cluster, is_steady};

const LIMIT: Duration = Duration::from_secs(60);

/// The coordinator that leads is held as it stores a new namespace, and loses the leadership in each way: another one
/// leads, whatever the first one still does, and the namespace is made once.
#[test]
fn test_each_loss_has_another_coordinator_lead() {
    crate::scenario("test_each_loss_has_another_coordinator_lead", || async {
        let cluster = Cluster::new(1, NonZeroUsize::MIN);
        cluster.start_all().await.unwrap();
        let coordinators = Coordinators::new(&cluster, 2).await;
        coordinators.start_all().await;
        let mut lease = 0;
        for loss in [Loss::Killed, Loss::Paused, Loss::Misled] {
            let leader = coordinators.wait_leader(lease, LIMIT).await.unwrap();
            let hold = coordinators.hold(leader, |step| matches!(step, Step::Store(_)));
            let name = format!("{loss:?}");
            coordinators
                .configure(|config| config.namespaces.push(namespace(&name, 1, 1)))
                .await;
            hold.reached(LIMIT).await.unwrap();
            lease = coordinators.leases();
            let lost = coordinators.lose(leader, hold, loss, LIMIT).await;
            assert_eq!(lost, Ok(()), "{loss:?}");
            if loss != Loss::Killed {
                assert_ne!(coordinators.leader(), Some(leader), "{loss:?}");
            }
            let made = coordinators.wait_status(LIMIT, "the namespace", |status| {
                status.namespaces.contains_key(&name) && is_steady(status)
            });
            assert_eq!(made.await, Ok(()), "{loss:?}");
        }
        let calls = coordinators.calls();
        let elections = calls.iter().filter(|c| c.method == Method::BecomeLeader);
        let shards: BTreeSet<_> = elections.map(|call| call.shard).collect();
        assert_eq!(shards.len(), 3, "{calls:?}");
        coordinators.check()
    });
}
