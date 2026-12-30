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

//! Scenarios of the races of the replication (docs/rust/5-testing.md §5),
//! reached through the schedule, a disk that holds an operation, crashes and
//! partitions.

#![cfg(compio_sim)]

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::time::{Duration, Instant};

use compio_sim::fs::{DiskOp, OpFilter};
use compio_sim::net::{self, Group};
use compio_sim::rand::below;
use oxia_error::Code;
use oxia_integration::{
    Client, Cluster, Coordinator, DATABASE_DIR, History, WAL_DIR, check_history, check_members,
    costly_scenario, counter, join, join_all, scenario, wait_caught_up, wait_until,
};
use oxia_proto::io::oxia::proto::v1::PutRequest;
use oxia_proto::replication::ServingStatus;

const CATCH_UP: Duration = Duration::from_secs(120);

const HOLD: Duration = Duration::from_secs(10);

#[test]
fn test_leader_fenced_while_it_applies_a_committed_put_acknowledges_it() {
    scenario(
        "test_leader_fenced_while_it_applies_a_committed_put_acknowledges_it",
        || async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let large = vec![b'v'; 1024 * 1024];
            let written = client.write(leader, "k", &large).await;
            history.record("k", &large, &written);
            cluster
                .restart_all()
                .await
                .expect("the servers start again");
            let leader = coordinator.elect_and_add_followers().await;

            let disk = cluster.disk(leader);
            let reads = OpFilter::any().under(DATABASE_DIR).kinds([DiskOp::Read]);
            let reads_before = disk.ops(&reads);
            disk.pause_at(1, HOLD, reads.clone());
            let held = Instant::now();
            let put = async {
                let written = client.write(leader, "k", b"v1").await;
                (written, Instant::now())
            };
            let fence = async {
                let is_reading = async || disk.ops(&reads) > reads_before;
                let reading =
                    wait_until(CATCH_UP, "the apply reads the database", is_reading).await;
                reading.expect("the put applies");
                let elected = coordinator.elect().await;
                (elected, Instant::now())
            };
            let ((written, acked_at), (elected, elected_at)) = join(put, fence).await;
            history.record("k", b"v1", &written);

            let mut failures = Vec::new();
            if let Err(status) = &written {
                failures.push(format!("the put whose apply was held failed: {status}"));
            }
            let new_leader = match elected {
                Ok(new_leader) if new_leader != leader => new_leader,
                elected => {
                    failures.push(format!(
                        "the election while the apply was held gave {elected:?}"
                    ));
                    return failures;
                }
            };
            if elected_at >= acked_at || acked_at - held < HOLD {
                failures.push(format!(
                    "the put was acknowledged {:?} after the hold, {:?} after the election ended, \
                     not once the held apply ended",
                    acked_at - held,
                    acked_at - elected_at,
                ));
            }
            for i in (0..cluster.len()).filter(|i| *i != new_leader) {
                if let Err(status) = coordinator.add_follower_with_retries(i).await {
                    failures.push(format!("server {i} doesn't follow: {status}"));
                }
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, new_leader).await);
            failures
        },
    );
}

#[test]
fn test_followers_learn_the_commit_offset_with_the_next_entry_or_alone() {
    scenario(
        "test_followers_learn_the_commit_offset_with_the_next_entry_or_alone",
        || async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let values: Vec<_> = (0..20).map(|n| (format!("k{n}"), format!("{n}"))).collect();
            let burst: Vec<Pin<Box<dyn Future<Output = _>>>> = values
                .iter()
                .map(|(key, value)| -> Pin<Box<dyn Future<Output = _>>> {
                    Box::pin(client.write(leader, key, value.as_bytes()))
                })
                .collect();
            for ((key, value), written) in values.iter().zip(join_all(burst).await) {
                history.record(key, value.as_bytes(), &written);
            }
            let written = client.write(leader, "lone", b"last").await;
            history.record("lone", b"last", &written);

            let mut failures = Vec::new();
            let head = match coordinator.check_status(leader).await {
                Ok(status) => status.head_offset,
                Err(status) => return vec![format!("leader {leader} answers {status}")],
            };
            for i in (0..cluster.len()).filter(|i| *i != leader) {
                let committed = async {
                    loop {
                        match coordinator.check_status(i).await {
                            Ok(status)
                                if status.status == ServingStatus::FOLLOWER
                                    && status.commit_offset == head =>
                            {
                                return;
                            }
                            _ => oxia_rt::sleep(Duration::from_millis(10)).await,
                        }
                    }
                };
                if oxia_rt::timeout(CATCH_UP, committed).await.is_err() {
                    failures.push(format!(
                        "follower {i} never learns the commit offset {head}"
                    ));
                }
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

/// The reads of the applies that the disks of the followers hold, and for how
/// long: the election and the start of the new leader wait for several of them.
const HELD_READS: u64 = 12;

const HELD_READ: Duration = Duration::from_secs(1);

const SESSION_TIMEOUT: Duration = Duration::from_secs(30);

/// Both followers hold the writes that the leader acknowledged, and know that
/// they are committed, but their disks hold back the applies. The leader
/// crashes, and one of them leads: it applies what it knows is committed before
/// it serves. The clients that read at once see every write, and the session that
/// one of these entries created is live, with its record.
#[test]
fn test_new_leader_applies_what_is_committed_before_it_serves() {
    scenario(
        "test_new_leader_applies_what_is_committed_before_it_serves",
        || async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let leader = coordinator.elect_and_add_followers().await;
            let large = vec![b'v'; MIB];
            let keys = ["k0", "k1", "k2", "k3"];
            for key in keys {
                let written = client.write(leader, key, &large).await;
                history.record(key, &large, &written);
            }
            // With nothing cached, an apply reads the record that it replaces from
            // the disk
            cluster
                .restart_all()
                .await
                .expect("the servers start again");
            let leader = coordinator.elect_and_add_followers().await;

            let reads = OpFilter::any().under(DATABASE_DIR).kinds([DiskOp::Read]);
            for follower in (0..cluster.len()).filter(|i| *i != leader) {
                for n in 1..=HELD_READS {
                    let disk = cluster.disk(follower);
                    disk.pause_at(n, HELD_READ, reads.clone());
                }
            }
            for key in keys {
                let written = client.write(leader, key, b"v1").await;
                history.record(key, b"v1", &written);
            }
            let session = client.create_session(leader, SESSION_TIMEOUT).await;
            let session = session.expect("the leader creates a session");
            let ephemeral = PutRequest {
                key: "ephemeral".into(),
                value: b"v".to_vec(),
                session_id: Some(session),
                ..PutRequest::default()
            };
            let written = client.write_record(leader, ephemeral).await;
            written.expect("the leader writes the record of a session");
            // The followers hear that the last entry is committed
            oxia_rt::sleep(Duration::from_millis(200)).await;

            let mut failures = Vec::new();
            let head = match coordinator.check_status(leader).await {
                Ok(status) => status.head_offset,
                Err(status) => return vec![format!("leader {leader} answers {status}")],
            };
            for follower in (0..cluster.len()).filter(|i| *i != leader) {
                match coordinator.check_status(follower).await {
                    Ok(status) if status.head_offset == head && status.commit_offset < head => {}
                    status => failures.push(format!(
                        "follower {follower} holds up to, and applied up to, {:?}, not all up to \
                         {head} and less",
                        status.map(|status| (status.head_offset, status.commit_offset))
                    )),
                }
            }
            cluster.crash(leader);
            let new_leader = coordinator.elect_with_retries().await;
            if let Err(status) = client.keep_alive(new_leader, session).await {
                failures.push(format!("the session isn't live: {status}"));
            }
            match client.get(new_leader, "ephemeral").await {
                Ok(Some(value)) if value == b"v" => {}
                read => failures.push(format!("the record of the session is {read:?}")),
            }
            failures.extend(check_history(&client, &history, new_leader).await);

            let ended = async || matches!(client.get(new_leader, "ephemeral").await, Ok(None));
            let ended = wait_until(2 * SESSION_TIMEOUT, "the end of the session", ended);
            failures.extend(ended.await.err());
            cluster
                .start(leader)
                .await
                .expect("the crashed leader starts");
            let leader = coordinator.elect_and_add_followers().await;
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

/// The writes of a backlog: small ones, then some of more than the windows of a
/// connection.
const SMALL_WRITES: usize = 20;

const LARGE_WRITES: usize = 3;

/// One way, between the leader and the follower: a large entry takes one round
/// trip after another.
const SLOW_LINK: Duration = Duration::from_millis(50);

/// How long the acks are held back: less than the keep-alive of the connection
/// waits, then more.
const HELD_ACKS: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(60)];

/// How long the leader takes to connect again, at most: its waits between two
/// tries grow up to one and two minutes.
const RECONNECTS: Duration = Duration::from_secs(300);

/// The network holds back what the only follower left sends, its acks and its
/// windows, while the leader has more to send it than a connection takes. Once
/// they go through again, the entries that the follower holds are committed at
/// once, though large ones are still on their way to it: the leader reads the acks
/// while it sends. Then they are held back until the connection dies: the leader
/// sends again what the follower holds already, and goes on.
#[test]
fn test_follower_whose_acks_are_held_back_catches_up_with_a_long_backlog() {
    scenario(
        "test_follower_whose_acks_are_held_back_catches_up_with_a_long_backlog",
        || async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let leader = coordinator.elect_and_add_followers().await;
            let [follower, third] = [1, 2].map(|n| (leader + n) % cluster.len());
            // A majority needs the follower
            cluster.kill(third);
            let [to, from] = [leader, follower].map(|i| cluster.machine(i));
            net::add_latency(to, from, SLOW_LINK);
            // The leader heard of the follower just before: it asks for no
            // keep-alive until the acks go through again
            let written = client.write(leader, "before", b"b").await;
            history.record("before", b"b", &written);

            net::partition_oneway(from, to);
            let small = (0..SMALL_WRITES).map(|n| (format!("small-{n}"), vec![b's']));
            let large = (0..LARGE_WRITES).map(|n| (format!("large-{n}"), vec![b'l'; 2 * MIB]));
            let backlog: Vec<_> = small.chain(large).collect();
            let writes = backlog
                .iter()
                .map(|(key, value)| -> Pin<Box<dyn Future<Output = _>>> {
                    Box::pin(async {
                        let written = client.write(leader, key, value).await;
                        (written, Instant::now())
                    })
                });
            let heal = async {
                oxia_rt::sleep(HELD_ACKS[0]).await;
                net::heal(from, to);
                Instant::now()
            };
            let (writes, healed_at) = join(join_all(writes.collect()), heal).await;

            let mut failures = Vec::new();
            for (n, ((key, value), (written, at))) in backlog.iter().zip(writes).enumerate() {
                history.record(key, value, &written);
                let after = at.checked_duration_since(healed_at);
                // The follower held the small ones since before
                let at_once = after.map(|after| after < 10 * SLOW_LINK);
                if written.is_err() || at_once != Some(n < SMALL_WRITES) {
                    failures.push(format!(
                        "the write of {key} ends {after:?} after the acks go through: {:?}",
                        written.err()
                    ));
                }
            }

            net::partition_oneway(from, to);
            let write = async {
                for n in 0.. {
                    let value = format!("{n}");
                    let written = client.write(leader, "after", value.as_bytes()).await;
                    history.record("after", value.as_bytes(), &written);
                    if written.is_ok() {
                        break;
                    }
                }
            };
            let heal = async {
                oxia_rt::sleep(HELD_ACKS[1]).await;
                net::heal_all();
            };
            let (written, ()) = join(oxia_rt::timeout(RECONNECTS, write), heal).await;
            if written.is_err() {
                failures.push(format!("no write is acknowledged within {RECONNECTS:?}"));
            }
            cluster
                .start(third)
                .await
                .expect("the killed server starts");
            if let Err(status) = coordinator.add_follower_with_retries(third).await {
                failures.push(format!("server {third} doesn't follow: {status}"));
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

/// A snapshot that has taken its place makes its member a follower, also when its leader crashes before
/// the answer reaches it.
#[test]
fn test_follower_whose_leader_crashes_once_its_snapshot_installs_follows() {
    costly_scenario(
        "test_follower_whose_leader_crashes_once_its_snapshot_installs_follows",
        || async move {
            let cores = NonZeroUsize::new(2).expect("2 is not 0");
            let cluster = Cluster::with_short_retention(3, cores);
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let follower = (leader + 1) % cluster.len();
            put_small(&client, leader, 5, &mut history).await;
            let head = lag_behind_trimmed_log(
                &cluster,
                &coordinator,
                &client,
                leader,
                follower,
                &mut history,
            )
            .await;
            let (leader, ()) = join(coordinator.elect_with_retries(), async {
                oxia_rt::sleep(Duration::from_secs(5)).await;
                net::heal_all();
            })
            .await;

            let disk = cluster.disk(follower);
            let opens = OpFilter::any().under(DATABASE_DIR).kinds([DiskOp::Lock]);
            let opens_before = disk.ops(&opens);
            disk.pause_at(1, HOLD, opens.clone());
            let (added, ()) = join(coordinator.add_follower_with_retries(follower), async {
                let opens_again = async || disk.ops(&opens) > opens_before;
                let opened = wait_until(CATCH_UP, "the database opens again", opens_again).await;
                opened.expect("the snapshot takes its place");
                cluster.crash(leader);
            })
            .await;
            oxia_rt::sleep(HOLD + Duration::from_secs(1)).await;

            let mut failures = Vec::new();
            if let Err(status) = added {
                failures.push(format!("the follower wasn't added: {status}"));
            }
            match coordinator.check_status(follower).await {
                Ok(status)
                    if status.term == coordinator.term()
                        && status.status == ServingStatus::FOLLOWER
                        && status.commit_offset >= head => {}
                status => failures.push(format!(
                    "the follower whose snapshot answer failed has {:?}, and doesn't follow with the \
                     snapshot up to {head} in term {}",
                    status.map(|status| (status.term, status.status, status.commit_offset)),
                    coordinator.term()
                )),
            }
            cluster
                .start(leader)
                .await
                .expect("the crashed leader starts");
            let leader = coordinator.elect_and_add_followers().await;
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

/// A member has all the entries from a snapshot, and none in its log. Its leader dies, and the only other member,
/// which has the entries in its log, starts again: it has forgotten which are committed, and a snapshot of its
/// database would hold less than the member has. It leads the next term, with the entries of its log alone: it can't
/// commit without the member, and doesn't make it wait for a snapshot. The shard has a leader again without the one
/// that died, and loses nothing.
#[test]
fn test_member_with_more_than_the_snapshot_of_the_next_leader_has_it_lead() {
    costly_scenario(
        "test_member_with_more_than_the_snapshot_of_the_next_leader_has_it_lead",
        || async move {
            let cores = NonZeroUsize::new(2).expect("2 is not 0");
            let cluster = Cluster::with_short_retention(3, cores);
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            let (first, next, member) = (0, 1, 2);
            for i in [first, next] {
                cluster.start(i).await.expect("a server starts");
            }
            let elected = coordinator.transfer(first).await;
            assert_eq!(elected.expect("a majority runs"), first);
            // Both trim their logs, or the member would get its entries on a stream
            client.outgrow_segment(first, &mut history).await;
            oxia_rt::sleep(TRIMS_OF_BOTH).await;
            put_small(&client, first, 5, &mut history).await;

            let snapshots = counter(SNAPSHOTS);
            cluster.start(member).await.expect("the member starts");
            coordinator
                .add_follower_with_retries(member)
                .await
                .expect("the member follows");
            let head = coordinator
                .check_status(first)
                .await
                .expect("the leader answers")
                .head_offset;
            let mut failures = Vec::new();
            let has_head = async || {
                let status = coordinator.check_status(member).await;
                status.is_ok_and(|status| status.commit_offset == head)
            };
            let sent = async || counter(SNAPSHOTS) > snapshots && has_head().await;
            if let Err(late) = wait_until(CATCH_UP, "the snapshot of the first leader", sent).await
            {
                return vec![late];
            }

            // The database of the next leader loses what it applied since its last flush
            cluster.kill(first);
            cluster.kill(next);
            cluster.start(next).await.expect("the next leader starts");
            // The coordinator connects to it again after a while, and an election calls it once
            let answers = async || {
                let status = coordinator.check_status(next).await;
                !status.is_err_and(|status| status.code() == Code::Unavailable)
            };
            let answered = wait_until(CATCH_UP, "the next leader", answers).await;
            answered.expect("the coordinator connects");
            // Alone, it opens the shard, which tells what it knows, and no leader is elected
            net::partition(cluster.machine(member), Group::outside());
            let alone = coordinator.elect().await;
            net::heal_all();
            if let Ok(leader) = alone {
                failures.push(format!("server {leader} leads without a majority"));
            }
            match coordinator.check_status(next).await {
                Ok(status) if status.commit_offset < head => {}
                status => failures.push(format!(
                    "the next leader is at {:?}, and has forgotten nothing up to {head}",
                    status.map(|status| status.commit_offset)
                )),
            }
            let snapshots = counter(SNAPSHOTS);
            let elected = oxia_rt::timeout(CATCH_UP, coordinator.elect_with_retries()).await;
            let Ok(leader) = elected else {
                failures.push(format!("no leader within {CATCH_UP:?}"));
                return failures;
            };
            if leader != next || counter(SNAPSHOTS) > snapshots {
                failures.push(format!("server {leader} leads, after a snapshot"));
            }
            let written = client.write(leader, "after", b"a").await;
            history.record("after", b"a", &written);
            failures.extend(written.err().map(|status| format!("the write: {status}")));
            failures.extend(check_history(&client, &history, leader).await);

            cluster.start(first).await.expect("the first leader starts");
            let leader = coordinator.elect_and_add_followers().await;
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures.extend(check_members(&cluster, &coordinator, &client, CATCH_UP).await);
            failures
        },
    );
}

/// After the first trim, how long the logs of the others take to be trimmed too.
const TRIMS_OF_BOTH: Duration = Duration::from_secs(60);

#[test]
fn test_follower_discards_the_entries_it_read_before_a_snapshot_installs() {
    costly_scenario(
        "test_follower_discards_the_entries_it_read_before_a_snapshot_installs",
        || async move {
            let cores = NonZeroUsize::new(2).expect("2 is not 0");
            let cluster = Cluster::with_short_retention(3, cores);
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let follower = (leader + 1) % cluster.len();
            put_small(&client, leader, APPLIED as usize, &mut history).await;
            cluster.kill(follower);

            let disk = cluster.disk(follower);
            let reads = OpFilter::any().under(WAL_DIR).kinds([DiskOp::Read]);
            let reads_before = disk.ops(&reads);
            for n in 1..=SLOW_READS {
                disk.pause_at(n, SLOW_READ, reads.clone());
            }
            cluster
                .start(follower)
                .await
                .expect("the crashed follower starts");
            // fanwal reads a chunk of 256 KiB at a time, which holds the entries
            let reads_log = async || disk.ops(&reads) > reads_before;
            let read = wait_until(CATCH_UP, "the follower reads its log", reads_log).await;
            read.expect("the follower applies its entries");
            let head = lag_behind_trimmed_log(
                &cluster,
                &coordinator,
                &client,
                leader,
                follower,
                &mut history,
            )
            .await;
            let snapshots = counter(SNAPSHOTS);
            let applying = disk.ops(&reads) - reads_before;
            net::heal_all();
            let is_sent = async || counter(SNAPSHOTS) > snapshots;
            let sent = wait_until(CATCH_UP, "the snapshot of the leader", is_sent).await;
            sent.expect("the follower needs a snapshot");
            disk.stop_failing();

            let mut failures = Vec::new();
            if applying >= APPLIED {
                failures.push(format!(
                    "the follower had read its {applying} entries before the snapshot came"
                ));
            }
            match coordinator.check_status(follower).await {
                Ok(status) if status.commit_offset >= head => {}
                status => failures.push(format!(
                    "the follower is at {:?} after the snapshot up to {head}",
                    status.map(|status| status.commit_offset)
                )),
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

const SNAPSHOTS: &str = "oxia_server_snapshots_completed_count_total";

const APPLIED: u64 = 50;

const SLOW_READS: u64 = 100;

const SLOW_READ: Duration = Duration::from_secs(20);

const MIB: usize = 1024 * 1024;

async fn put_small(client: &Client<'_>, leader: usize, count: usize, history: &mut History) {
    for n in 0..count {
        let (key, value) = (format!("small-{n}"), format!("{n}"));
        let written = client.write(leader, &key, value.as_bytes()).await;
        history.record(&key, value.as_bytes(), &written);
    }
}

async fn lag_behind_trimmed_log(
    cluster: &Cluster,
    coordinator: &Coordinator<'_>,
    client: &Client<'_>,
    leader: usize,
    follower: usize,
    history: &mut History,
) -> i64 {
    let others = (0..cluster.len())
        .filter(|i| *i != follower)
        .fold(Group::outside(), |others, i| others.and(cluster.machine(i)));
    net::partition(cluster.machine(follower), others);
    client.outgrow_segment(leader, history).await;
    coordinator
        .check_status(leader)
        .await
        .expect("the leader answers")
        .head_offset
}

/// How long the disk of a follower holds an append: the leader connects again meanwhile.
const HELD_APPEND: Duration = Duration::from_secs(2);

const ROUNDS: usize = 5;

/// The disk of a follower holds the entries that it appends, and its connection to the
/// leader breaks: the leader opens its next stream while they are in flight. The
/// follower serves it once they are durable, and catches up with the writes that came
/// meanwhile, though nothing breaks the connection again. No acknowledged write is lost,
/// and the members hold the same records.
#[test]
fn test_follower_takes_the_next_stream_while_its_disk_holds_entries() {
    scenario(
        "test_follower_takes_the_next_stream_while_its_disk_holds_entries",
        || async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let mut leader = coordinator.elect_and_add_followers().await;
            let appends = [DiskOp::Write, DiskOp::DataSync, DiskOp::Sync];
            let appends = OpFilter::any().under(WAL_DIR).kinds(appends);
            for round in 0..ROUNDS {
                let follower = (leader + 1) % cluster.len();
                let disk = cluster.disk(follower);
                disk.pause_at(1, HELD_APPEND, appends.clone());
                let [to, from] = [leader, follower].map(|i| cluster.machine(i));
                for part in ["before", "after"] {
                    for n in 0..=below(4) {
                        let key = format!("{part}-{round}-{n}");
                        let written = client.write(leader, &key, key.as_bytes()).await;
                        history.record(&key, key.as_bytes(), &written);
                    }
                    if part == "before" {
                        net::reset(to, from);
                    }
                }
                if let Err(behind) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                    return behind;
                }
                if below(3) == 0 {
                    leader = coordinator.elect_and_add_followers().await;
                }
            }
            let mut failures = check_history(&client, &history, leader).await;
            failures.extend(check_members(&cluster, &coordinator, &client, CATCH_UP).await);
            failures
        },
    );
}
