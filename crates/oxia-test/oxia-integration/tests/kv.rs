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

//! Scenarios of the key-value API (docs/rust/5-testing.md §5.2): rounds of
//! puts on a few keys, a fault after each round, then the checks of what the
//! cluster kept against what its clients were told, per key
//! ([`History::check`]).

#![cfg(compio_sim)]

use std::num::NonZeroUsize;
use std::time::Duration;

use compio_sim::net::{self, Group};
use oxia_integration::{
    Client, Cluster, Coordinator, History, check_history, scenario, wait_caught_up, wait_until,
};
use oxia_rt::spawn;

/// The rounds of a scenario, each of `PUTS` puts to `KEYS` keys, then a fault.
const ROUNDS: usize = 4;
const PUTS: usize = 6;
const KEYS: u64 = 3;

/// How long the followers have, once the faults stop, to catch up with the
/// leader.
const CATCH_UP: Duration = Duration::from_secs(120);

/// How long the client and the coordinator have, once a fault is healed, to reach
/// the leader again. A dial that started under a clog still fails, after 20 s, as
/// its packets come when the clog was to end; the next one goes through.
const RECONNECTS: Duration = Duration::from_secs(30);

/// The leader crashes after each round, losing what its disk didn't sync, and
/// comes back as a follower of a new leader: every acknowledged put survives,
/// none is applied twice or out of order, and the followers catch up.
#[test]
fn test_kv_survives_leader_crashes() {
    scenario("test_kv_survives_leader_crashes", || async move {
        let cluster = started_cluster().await;
        let coordinator = Coordinator::new(&cluster);
        let client = Client::new(&cluster);
        let mut history = History::new();
        let mut leader = coordinator.elect_and_add_followers().await;
        for round in 0..ROUNDS {
            put_round(&client, leader, round, &mut history).await;
            cluster.crash(leader);
            cluster
                .start(leader)
                .await
                .expect("a crashed server starts");
            leader = coordinator.elect_and_add_followers().await;
        }
        check(&cluster, &coordinator, &client, &history).await
    });
}

/// The network between the clients and the leader resets, holds and slows
/// down the calls, so that some lose their responses after the server applied
/// them, and a random server crashes after each round: a put whose call failed
/// may or may not be applied, and every acknowledged one survives.
#[test]
fn test_kv_survives_lost_responses() {
    scenario("test_kv_survives_lost_responses", || async move {
        let cluster = started_cluster().await;
        let coordinator = Coordinator::new(&cluster);
        let client = Client::new(&cluster);
        let mut history = History::new();
        let mut leader = coordinator.elect_and_add_followers().await;
        for round in 0..ROUNDS {
            faulty_put_round(&cluster, &client, leader, round, &mut history).await;
            let crashed = usize::try_from(compio_sim::rand::u64() % 3).expect("a server's index");
            cluster.crash(crashed);
            cluster
                .start(crashed)
                .await
                .expect("a crashed server starts");
            if crashed == leader {
                leader = coordinator.elect_and_add_followers().await;
            } else {
                coordinator
                    .add_follower_with_retries(crashed)
                    .await
                    .expect("no other election runs");
            }
        }
        let reached = async || coordinator.leader_serves().await;
        wait_until(RECONNECTS, "the connection of the coordinator", reached)
            .await
            .expect("the leader serves, and no fault is left");
        check(&cluster, &coordinator, &client, &history).await
    });
}

/// A cluster of 3 servers of 2 cores each, all started.
async fn started_cluster() -> Cluster {
    let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
    for i in 0..cluster.len() {
        cluster.start(i).await.expect("a server starts");
    }
    cluster
}

/// Puts `PUTS` values of round `round`, each to a random key of `KEYS`,
/// through server `leader`, and records them in `history`. Each value is
/// unique, so a read tells which put it sees.
async fn put_round(client: &Client<'_>, leader: usize, round: usize, history: &mut History) {
    for n in 0..PUTS {
        let key = format!("k{}", compio_sim::rand::u64() % KEYS);
        let value = format!("{round}-{n}");
        let result = client.write(leader, &key, value.as_bytes()).await;
        history.record(&key, value.as_bytes(), &result);
    }
}

/// The check phase: the followers catch up with the leader, then every key
/// is read on the leader and checked against the history.
async fn check(
    cluster: &Cluster,
    coordinator: &Coordinator<'_>,
    client: &Client<'_>,
    history: &History,
) -> Vec<String> {
    if let Err(failures) = wait_caught_up(cluster, coordinator, CATCH_UP).await {
        return failures;
    }
    let leader = coordinator.leader().expect("checked: a leader");
    check_history(client, history, leader).await
}

/// Puts as [`put_round`] does, each with a fault of the network during it, which is
/// healed after it. Each put starts once the client reaches the leader: between two
/// dials, its calls fail at once, and as they take no time, so would every other put
/// of the round.
async fn faulty_put_round(
    cluster: &Cluster,
    client: &Client<'_>,
    leader: usize,
    round: usize,
    history: &mut History,
) {
    let machine = cluster.machine(leader);
    for n in 0..PUTS {
        let key = format!("k{}", compio_sim::rand::u64() % KEYS);
        let value = format!("{round}-{n}");
        let reached = async || client.get(leader, &key).await.is_ok();
        wait_until(RECONNECTS, "the connection of the client", reached)
            .await
            .expect("the leader serves, and no fault is left");
        let fault = compio_sim::rand::u64() % 4;
        let after = Duration::from_millis(compio_sim::rand::u64() % 5);
        let injected = spawn({
            async move {
                oxia_rt::sleep(after).await;
                match fault {
                    0 => net::reset(Group::outside(), machine),
                    1 => net::clog(Group::outside(), machine, Duration::from_secs(40)),
                    2 => net::add_latency(Group::outside(), machine, Duration::from_millis(200)),
                    _ => {}
                }
            }
        });
        let result = client.write(leader, &key, value.as_bytes()).await;
        history.record(&key, value.as_bytes(), &result);
        injected.await.expect("it ends");
        net::heal_all();
    }
}
