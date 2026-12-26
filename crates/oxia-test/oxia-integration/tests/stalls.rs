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

//! Scenarios of a shard that changes while a client stops reading
//! (docs/rust/5-testing.md §5): it doesn't hold up the calls that come meanwhile.

#![cfg(compio_sim)]

use std::num::NonZeroUsize;
use std::time::Duration;

use oxia_integration::{
    Client, Cluster, Coordinator, History, StalledScan, check_history, scenario, wait_caught_up,
};

const CORES: NonZeroUsize = NonZeroUsize::new(2).expect("2 is not 0");

const CATCH_UP: Duration = Duration::from_secs(120);

/// How long a change of the shard takes at most, when nothing holds it up.
const PROMPT: Duration = Duration::from_secs(10);

/// The records of a MiB that a client scans: two fill a message of the leader, which
/// has a few messages ready while the connection takes the first.
const SCANNED: usize = 10;

/// A cluster whose leader sends a scan to a client that doesn't read it, and so stays
/// in the middle of it.
struct Stalled<'c> {
    cluster: &'c Cluster,
    coordinator: Coordinator<'c>,
    client: Client<'c>,
    history: History,
    leader: usize,
    scan: StalledScan,
}

impl<'c> Stalled<'c> {
    async fn new(cluster: &'c Cluster) -> Self {
        let coordinator = Coordinator::new(cluster);
        let client = Client::new(cluster);
        let mut history = History::new();
        cluster.start_all().await.expect("the servers start");
        let leader = coordinator.elect_and_add_followers().await;
        let value = vec![b's'; 1024 * 1024];
        for n in 0..SCANNED {
            let key = format!("scanned-{n}");
            let written = client.write(leader, &key, &value).await;
            history.record(&key, &value, &written);
        }
        let scan = client.stall_scan(leader).await;
        oxia_rt::sleep(Duration::from_secs(1)).await;
        Stalled {
            cluster,
            coordinator,
            client,
            history,
            leader,
            scan: scan.expect("the leader takes the scan"),
        }
    }

    /// Has the client read on: it gets the whole scan, or learns that it ended
    /// before. Then elects a leader, which has every acknowledged write.
    async fn read_on(self) -> Vec<String> {
        let mut failures = Vec::new();
        match oxia_rt::timeout(PROMPT, self.scan.read_on()).await {
            Ok(Ok(records)) if records.len() == SCANNED => {}
            Ok(Err(_)) => {}
            Ok(Ok(records)) => {
                failures.push(format!("the scan ends with {} records", records.len()));
            }
            Err(_) => failures.push(format!("the scan doesn't end within {PROMPT:?}")),
        }
        let leader = self.coordinator.elect_and_add_followers().await;
        let caught_up = wait_caught_up(self.cluster, &self.coordinator, CATCH_UP).await;
        failures.extend(caught_up.err().into_iter().flatten());
        failures.extend(check_history(&self.client, &self.history, leader).await);
        failures
    }
}

/// The server whose scan is stalled follows another leader.
#[test]
fn test_stalled_scan_does_not_hold_up_a_new_term() {
    scenario(
        "test_stalled_scan_does_not_hold_up_a_new_term",
        |_| async move {
            let cluster = Cluster::new(3, CORES);
            let stalled = Stalled::new(&cluster).await;
            let elected = stalled.coordinator.transfer((stalled.leader + 1) % 3);
            match oxia_rt::timeout(PROMPT, elected).await {
                Ok(Ok(leader)) if leader != stalled.leader => stalled.read_on().await,
                elected => vec![format!("the election gives {elected:?} within {PROMPT:?}")],
            }
        },
    );
}
