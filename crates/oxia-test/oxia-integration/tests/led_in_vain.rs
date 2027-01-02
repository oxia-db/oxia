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

//! A scenario of servers that led in vain, whose entries nobody else got (docs/rust/5-testing.md §5).

#![cfg(compio_sim)]

use std::num::NonZeroUsize;
use std::time::Duration;

use compio_sim::net;
use compio_sim::rand::below;
use oxia_error::Code;
use oxia_integration::{
    Client, Cluster, Coordinator, History, check_history, check_members, scenario, wait_caught_up,
    wait_until,
};

const CATCH_UP: Duration = Duration::from_secs(120);

/// How long three servers take at most to elect a leader, and to follow it.
const ELECTS: Duration = Duration::from_secs(300);

/// Two servers lead in turn, up to two times each, and each is cut off as it wins: its entries reach nobody,
/// and have the offsets of those of the other one. Then one of the two leads with the third server, which
/// commits its entries, and the other one comes back. It drops its own, whatever terms they are of, and takes
/// those of the leader: the election ends, no acknowledged write is lost, and the members hold the same records.
#[test]
fn test_server_that_led_in_vain_drops_its_entries_for_the_committed_ones() {
    scenario(
        "test_server_that_led_in_vain_drops_its_entries_for_the_committed_ones",
        || async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let first = coordinator.elect_and_add_followers().await;
            let written = Client::new(&cluster).write(first, "k", b"0").await;
            history.record("k", b"0", &written);
            if let Err(behind) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                return behind;
            }

            let mut pair = [first, (first + 1) % cluster.len()];
            let mut heads = [head(&coordinator, first).await; 2];
            for n in 0..2 + below(3) {
                let last = &mut heads[usize::from(n % 2 == 1)];
                let leader = pair[usize::from(n % 2 == 1)];
                let led = lead_in_vain(&cluster, &coordinator, &mut history, leader).await;
                if led <= std::mem::replace(last, led) {
                    let term = coordinator.term();
                    return vec![format!("server {leader} appends nothing in term {term}")];
                }
            }

            if below(2) == 0 {
                pair.reverse();
            }
            let [back, late] = pair;
            cluster.start(back).await.expect("the server starts");
            let leader = coordinator.elect_with_retries().await;
            let written = Client::new(&cluster).write(leader, "k", b"1").await;
            history.record("k", b"1", &written);
            cluster.start(late).await.expect("the server starts");
            let elected = coordinator.elect_and_add_followers();
            let Ok(leader) = oxia_rt::timeout(ELECTS, elected).await else {
                let failure = format!("no leader within {ELECTS:?} once server {late} is back");
                return vec![failure];
            };
            let client = Client::new(&cluster);
            let written = client.write(leader, "k", b"2").await;
            history.record("k", b"2", &written);

            let mut failures = Vec::new();
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures.extend(check_members(&cluster, &coordinator, &client, CATCH_UP).await);
            failures
        },
    );
}

/// Has server `leader` win the next term while it reaches no other server, and die with what it then appends:
/// up to three writes of a client, or, if it started again, the first entry of its term alone, as it then
/// waits for another server to commit the entries that it has. Returns the offset of its last entry.
async fn lead_in_vain(
    cluster: &Cluster,
    coordinator: &Coordinator<'_>,
    history: &mut History,
    leader: usize,
) -> i64 {
    if !cluster.is_running(leader) {
        cluster.start(leader).await.expect("the server starts");
    }
    let machine = cluster.machine(leader);
    for other in (0..cluster.len()).filter(|i| *i != leader) {
        net::partition(machine, cluster.machine(other));
        // What it sends on a connection from before would arrive once the partition ends
        net::reset(machine, cluster.machine(other));
    }
    // The connection of the coordinator can be in its backoff
    let is_reached = async || match coordinator.check_status(leader).await {
        Err(status) => status.code() != Code::Unavailable,
        Ok(_) => true,
    };
    let reached = wait_until(CATCH_UP, "the connection to the server", is_reached).await;
    reached.expect("the coordinator reaches the server");
    let _ = coordinator.transfer(leader).await;
    let (client, term) = (Client::new(cluster), coordinator.term());
    for n in 0..=below(3) {
        let (key, value) = (format!("in-vain-{term}"), format!("{n}"));
        let written = client.write(leader, &key, value.as_bytes()).await;
        history.record(&key, value.as_bytes(), &written);
    }
    let head = head(coordinator, leader).await;
    cluster.kill(leader);
    net::heal_all();
    head
}

/// The offset of the last entry of server `i`, or -1.
async fn head(coordinator: &Coordinator<'_>, i: usize) -> i64 {
    let status = coordinator.check_status(i).await;
    status.map_or(-1, |status| status.head_offset)
}
