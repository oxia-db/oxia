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

//! Scenarios of the split of a shard (docs/rust/5-testing.md §5): the members of
//! its children start from snapshots of the parent, whose leader they then
//! observe, and go on without it.

#![cfg(compio_sim)]

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::iter::once;
use std::num::NonZeroUsize;
use std::ops::RangeInclusive;
use std::pin::Pin;
use std::time::Duration;

use compio_sim::fs::{CrashPoint, Disk, DiskFaults, DiskOp, OpFilter};
use compio_sim::net::{self, Group};
use compio_sim::rand::{below, chance};
use oxia_error::Code;
use oxia_integration::{
    Client, Cluster, Coordinator, DATABASE_DIR, History, Split, WAL_DIR, add_followers,
    check_history, check_members, install_dir, join, join_all, scenario, wait_caught_up,
    wait_until,
};
use oxia_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::GetResponse;

const CORES: NonZeroUsize = NonZeroUsize::new(2).expect("2 is not 0");

const CATCH_UP: Duration = Duration::from_secs(120);

const HALF: u32 = u32::MAX / 2;

/// The hashes of the keys of each child of a split.
const RANGES: [RangeInclusive<u32>; 2] = [0..=HALF, HALF + 1..=u32::MAX];

/// The clients that write to the parent while it splits.
const WRITERS: usize = 2;

/// How long a disk holds a write of the files of a snapshot.
const HELD_INSTALL: Duration = Duration::from_millis(500);

/// How much later than the others a server gets what they send it, and they what it
/// sends.
const LATE: Duration = Duration::from_millis(300);

/// A shard splits while clients write to it, and its leader changes while members
/// of a child install its snapshots: the split starts over, and deletes what they
/// have. The child then leads with the records of its range, all of them and no
/// other one, while its leader deletes the others and after, and its members hold
/// the same.
///
/// The seed picks one child of the two, and no server has the other: each member of
/// a shard takes 130 MiB here. The test of the driver splits into both.
#[test]
fn test_split_child_holds_the_records_of_its_range() {
    scenario(
        "test_split_child_holds_the_records_of_its_range",
        |_| async move {
            let cluster = Cluster::new(3, CORES);
            let parent = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let leader = parent.elect_and_add_followers().await;
            put(&client, leader, keys("before"), &mut history).await;

            let history = RefCell::new(history);
            let range = RANGES[below(2) as usize].clone();
            let split = Split::new(&parent, once(range.clone()));
            let child = split.child(0);
            let over = Cell::new(false);
            let writes = (0..WRITERS).map(|writer| -> Pin<Box<dyn Future<Output = _>>> {
                let (client, history, over) = (&client, &history, &over);
                let parent = &parent;
                Box::pin(async move {
                    for n in 0.. {
                        // Once the child leads, the parent is gone
                        if over.get() || !child.elected().is_empty() {
                            break;
                        }
                        if let Some(leader) = parent.leader() {
                            let key = format!("during-{writer}-{n}");
                            let written = client.write(leader, &key, b"d").await;
                            history.borrow_mut().record(&key, b"d", &written);
                        }
                        oxia_rt::sleep(Duration::from_millis(below(200))).await;
                    }
                })
            });
            let splits = async {
                let installs = installs_of(child.shard());
                let held = below(cluster.len() as u64) as usize;
                for i in 0..cluster.len() {
                    if i == held || chance(0.5) {
                        let disk = cluster.disk(i);
                        disk.pause_at(1, HELD_INSTALL, installs.clone());
                    }
                }
                let started = split.bootstrap().await;
                started.map_err(|status| vec![format!("the split doesn't start: {status}")])?;
                let installing = async || cluster.disk(held).ops(&installs) > 0;
                let installing = wait_until(CATCH_UP, "the install", installing).await;
                installing.map_err(|failure| vec![failure])?;
                let elected = parent.transfer((leader + 1) % cluster.len()).await;
                let leader = elected.map_err(|status| vec![format!("no new leader: {status}")])?;
                add_followers(&cluster, &parent, CATCH_UP).await?;
                // The parent commits its entries without the late server, which can
                // be the one that leads the child
                let late = (leader + 1 + below(2) as usize) % cluster.len();
                for i in (0..cluster.len()).filter(|i| *i != late) {
                    net::add_latency(cluster.machine(late), cluster.machine(i), LATE);
                }
                let split = oxia_rt::timeout(CATCH_UP, split.run()).await;
                split.map_err(|_| vec![format!("the split takes more than {CATCH_UP:?}")])
            };
            let splits = async {
                let splits = splits.await;
                over.set(true);
                splits
            };
            let (splits, _) = join(splits, join_all(writes.collect())).await;
            if let Err(failures) = splits {
                return failures;
            }

            let mut history = history.into_inner();
            let client = Client::of_shard(&cluster, child.shard());
            let leader = child.leader().expect("the split is final");
            // While it still has the records of the other child
            let mut failures = check_range(&client, leader, &range, &history).await;
            net::heal_all();
            failures.extend(settle(&cluster, child, leader).await);
            let own = |key: &String| range.contains(&xxh332(key.as_bytes()));
            put(&client, leader, keys("after").filter(own), &mut history).await;
            failures.extend(check_range(&client, leader, &range, &history).await);
            failures.extend(check_members(&cluster, child, &client, CATCH_UP).await);
            failures
        },
    );
}

/// The member that is to lead a split child dies once the snapshot of the parent is in its place, at
/// an operation of its disk that the seed picks, and starts again. The parent may send it the
/// snapshot again, which its disk then takes slowly, and the split goes on. The member leads the
/// child with the records of its range, all of them and no other one.
#[test]
fn test_split_child_whose_leader_died_as_it_installed_holds_its_range() {
    scenario(
        "test_split_child_whose_leader_died_as_it_installed_holds_its_range",
        |_| async move {
            let cluster = Cluster::new(3, CORES);
            let parent = Coordinator::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let mut leader = parent.elect_and_add_followers().await;
            // The first server is to lead the child, and the parent has to outlive it
            if leader == 0 {
                leader = parent.transfer(1).await.expect("another server leads");
                if let Err(others) = add_followers(&cluster, &parent, CATCH_UP).await {
                    return others;
                }
            }
            let client = Client::new(&cluster);
            put(&client, leader, keys("before"), &mut history).await;
            let range = RANGES[below(2) as usize].clone();
            let split = Split::new(&parent, once(range.clone()));
            let child = split.child(0);
            split.reset(0).await.expect("the child starts");
            let member = child.leader().expect("a member is to lead the child");
            assert_ne!(member, leader);

            let disk = cluster.disk(member);
            let [_, takes_its_place, ..] = replacements_of(child.shard());
            for i in 0..cluster.len() {
                split.observe(0, i).await.expect("the member observes");
            }
            if let Err(failure) = hold(disk, 1, &takes_its_place, HELD_INSTALL).await {
                return vec![failure];
            }
            let step = 1 + below(OPENING / 2);
            if let Err(failure) = hold(disk, step, &OpFilter::any(), HINDERED).await {
                return vec![failure];
            }
            cluster.kill(member);
            for n in 1..=HELD_INSTALLS {
                disk.pause_at(n, 20 * HELD_INSTALL, installs_of(child.shard()));
            }
            let started = cluster.start(member).await;
            started.expect("the killed server starts");
            let split = async {
                split.catch_up().await?;
                split.cut_over().await?;
                split.finalize().await?;
                child.transfer(member).await
            };
            let leader = match split.await {
                Ok(leader) => leader,
                Err(status) => return vec![format!("the split fails with {status}")],
            };

            let client = Client::of_shard(&cluster, child.shard());
            let mut failures = check_range(&client, leader, &range, &history).await;
            if let Err(others) = add_followers(&cluster, child, CATCH_UP).await {
                failures.extend(others);
            }
            failures.extend(settle(&cluster, child, leader).await);
            let own = |key: &String| range.contains(&xxh332(key.as_bytes()));
            put(&client, leader, keys("after").filter(own), &mut history).await;
            failures.extend(check_range(&client, leader, &range, &history).await);
            failures.extend(check_members(&cluster, child, &client, CATCH_UP).await);
            failures
        },
    );
}

/// The coordinator can't reach the leader of a split child while both of its
/// followers install its snapshots: they elect one of them, which has every
/// acknowledged write.
#[test]
fn test_election_while_both_followers_install_a_snapshot_keeps_the_writes() {
    scenario(
        "test_election_while_both_followers_install_a_snapshot_keeps_the_writes",
        |_| async move {
            elect_while_both_followers_install(|cluster, leader| {
                net::partition(Group::outside(), cluster.machine(leader));
            })
            .await
        },
    );
}

/// The leader of a split child has a slow disk, and so records the new term late,
/// while both of its followers install its snapshots: the member that they elect,
/// or it, has every acknowledged write.
#[test]
fn test_election_while_a_slow_leader_sends_both_snapshots_keeps_the_writes() {
    scenario(
        "test_election_while_a_slow_leader_sends_both_snapshots_keeps_the_writes",
        |_| async move {
            elect_while_both_followers_install(|cluster, leader| {
                let slow = DiskFaults::new().slow(1.0, 5 * HELD_INSTALL);
                cluster.disk(leader).set_faults(slow);
            })
            .await
        },
    );
}

/// The follower of a split child that has the last acknowledged entries in its log
/// alone dies as the snapshot of its leader, whole on its disk, takes the place of its
/// files: before one of the operations that do it, which the seed picks. Its leader dies
/// too. The followers elect one of them, which has every acknowledged write: the dead
/// one starts again with all that it had, or with the snapshot.
#[test]
fn test_kill_while_a_snapshot_takes_its_place_keeps_the_writes() {
    scenario(
        "test_kill_while_a_snapshot_takes_its_place_keeps_the_writes",
        |_| async move {
            let cluster = Cluster::new(3, CORES);
            let parent = Coordinator::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let leader = parent.elect_and_add_followers().await;
            let split = Split::new(&parent, once(0..=u32::MAX));
            let child = split.child(0);
            let seeded = seed_child(&cluster, &parent, &split, leader, &mut history).await;
            let [lagging, restarted] = match seeded {
                Ok(followers) => followers,
                Err(failure) => return vec![failure],
            };

            // The other follower has no snapshot either by the election
            for n in 1..=HELD_INSTALLS {
                let disk = cluster.disk(lagging);
                disk.pause_at(n, HELD_INSTALL, installs_of(child.shard()));
            }
            let steps = replacements_of(child.shard());
            let step = &steps[usize::try_from(below(steps.len() as u64)).expect("a step")];
            net::heal_all();
            if let Err(failure) = hold(cluster.disk(restarted), 1, step, HINDERED).await {
                return vec![failure];
            }
            cluster.kill(leader);
            cluster.kill(restarted);
            let started = cluster.start(restarted).await;
            started.expect("the killed server starts");
            go_on_without(leader, &cluster, child, &mut history).await
        },
    );
}

/// The process of the same follower dies once the snapshot is in the place of its database, but
/// before one of the two syncs that make it durable. The next one has the log to remove, and its
/// machine loses power as it opens the shard: before or after an operation of its disk, which the
/// seed picks. It starts again with all that it had, or with the snapshot.
#[test]
fn test_power_loss_after_a_kill_while_a_snapshot_takes_its_place_keeps_the_writes() {
    scenario(
        "test_power_loss_after_a_kill_while_a_snapshot_takes_its_place_keeps_the_writes",
        |_| async move {
            let cluster = Cluster::new(3, CORES);
            let parent = Coordinator::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let leader = parent.elect_and_add_followers().await;
            let split = Split::new(&parent, once(0..=u32::MAX));
            let child = split.child(0);
            let seeded = seed_child(&cluster, &parent, &split, leader, &mut history).await;
            let [_, restarted] = match seeded {
                Ok(followers) => followers,
                Err(failure) => return vec![failure],
            };

            let disk = cluster.disk(restarted);
            let [_, takes_its_place, ..] = replacements_of(child.shard());
            net::heal(cluster.machine(leader), cluster.machine(restarted));
            if let Err(failure) = hold(disk, 1, &takes_its_place, HELD_INSTALL).await {
                return vec![failure];
            }
            let [to, from] = [
                format!("{DATABASE_DIR}/default"),
                format!("{DATABASE_DIR}/snapshots/shard-{}", child.shard()),
            ];
            let side = if chance(0.5) { to } else { from };
            let sync = OpFilter::any().under(side).kinds([DiskOp::DirSync]);
            if let Err(failure) = hold(disk, 1, &sync, HINDERED).await {
                return vec![failure];
            }
            cluster.kill(leader);
            cluster.kill(restarted);
            let started = cluster.start(restarted).await;
            started.expect("the killed server starts");
            // The election opens the shard
            let power_loss = lose_power(&cluster, restarted, OPENING);
            join(child.elect_with_retries(), power_loss).await;
            go_on_without(leader, &cluster, child, &mut history).await
        },
    );
}

/// The same follower stops at an operation of its disk, whichever, from the first write of the
/// snapshot on: its process dies, or its machine loses power. So it may, up to twice more, as it
/// opens the shard again. Its leader dies too. The followers elect one of them, which has every
/// acknowledged write.
#[test]
fn test_stops_at_any_operation_of_an_install_keep_the_writes() {
    scenario(
        "test_stops_at_any_operation_of_an_install_keep_the_writes",
        |_| async move {
            let cluster = Cluster::new(3, CORES);
            let parent = Coordinator::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let leader = parent.elect_and_add_followers().await;
            let split = Split::new(&parent, once(0..=u32::MAX));
            let child = split.child(0);
            let seeded = seed_child(&cluster, &parent, &split, leader, &mut history).await;
            let [_, restarted] = match seeded {
                Ok(followers) => followers,
                Err(failure) => return vec![failure],
            };

            let installs = installs_of(child.shard());
            net::heal(cluster.machine(leader), cluster.machine(restarted));
            let disk = cluster.disk(restarted);
            if let Err(failure) = hold(disk, 1, &installs, HELD_INSTALL).await {
                return vec![failure];
            }
            stop(&cluster, restarted, INSTALLING).await;
            cluster.kill(leader);
            let stops = below(3);
            let more_stops = async {
                for _ in 0..stops {
                    stop(&cluster, restarted, OPENING).await;
                }
            };
            join(child.elect_with_retries(), more_stops).await;
            go_on_without(leader, &cluster, child, &mut history).await
        },
    );
}

/// The operations of a disk, about, that install a small snapshot and open its shard.
const INSTALLING: u64 = 200;

/// Those that finish the install of a snapshot and open its shard.
const OPENING: u64 = 70;

/// How long a disk has nothing to do once an install or an election is over.
const RESTS: Duration = Duration::from_secs(3);

/// Stops server `i` at one of the next `steps` operations of its disk, which the seed picks, and
/// starts it again: its process dies before the operation, or its machine [loses
/// power](lose_power).
async fn stop(cluster: &Cluster, i: usize, steps: u64) {
    if chance(0.5) {
        return lose_power(cluster, i, steps).await;
    }
    let (disk, any) = (cluster.disk(i), OpFilter::any());
    let n = 1 + below(steps);
    disk.pause_at(n, HINDERED, any.clone());
    let nth = disk.ops(&any) + n;
    let _ = wait_until(RESTS, "the operation", async || disk.ops(&any) >= nth).await;
    cluster.kill(i);
    disk.stop_failing();
    let started = cluster.start(i).await;
    started.expect("the killed server starts");
}

/// The machine of server `i` loses power before or after one of the next `steps` operations of its
/// disk, which the seed picks, or once the disk has nothing to do. The server then starts again.
async fn lose_power(cluster: &Cluster, i: usize, steps: u64) {
    let disk = cluster.disk(i);
    let point = if chance(0.5) {
        CrashPoint::Before
    } else {
        CrashPoint::After
    };
    disk.crash_at(1 + below(steps), point, OpFilter::any());
    let _ = wait_until(RESTS, "the power loss", async || disk.is_crashed()).await;
    cluster.kill(i);
    if !disk.is_crashed() {
        disk.stop_failing();
        disk.power_loss();
    }
    disk.restart();
    let started = cluster.start(i).await;
    started.expect("the crashed server starts");
}

/// Elects a leader of `child` while its former one, `dead`, is down: it has every write that
/// `history` says. Then `child` goes on with its log, and with `dead`.
async fn go_on_without(
    dead: usize,
    cluster: &Cluster,
    child: &Coordinator<'_>,
    history: &mut History,
) -> Vec<String> {
    let elected = child.elect_with_retries().await;
    let client = Client::of_shard(cluster, child.shard());
    let mut failures = check_history(&client, history, elected).await;

    let started = cluster.start(dead).await;
    started.expect("the killed server starts");
    net::heal_all();
    if let Err(others) = add_followers(cluster, child, CATCH_UP).await {
        failures.extend(others);
    }
    let elected = child.leader().unwrap_or(elected);
    failures.extend(settle(cluster, child, elected).await);
    put(&client, elected, keys("after"), history).await;
    failures.extend(check_members(cluster, child, &client, CATCH_UP).await);
    failures
}

/// The operations on the disk of a server that put a snapshot in the place of its files
/// of `shard`, in their order: its database moves to its backup, the snapshot to its
/// place, then the log goes, and last the mark that says that it has to.
fn replacements_of(shard: i64) -> [OpFilter; 4] {
    let dir = format!("{DATABASE_DIR}/default/shard-{shard}");
    let renames = |path: &str| OpFilter::any().under(path).kinds([DiskOp::Rename]);
    let mark = format!("{dir}/temporary.000000.dbtmp");
    [
        renames(&format!("{dir}-backup")),
        OpFilter::any()
            .under(install_dir(shard))
            .kinds([DiskOp::Rename]),
        renames(&format!("{WAL_DIR}/default/shard-{shard}")),
        OpFilter::any().under(mark).kinds([DiskOp::Unlink]),
    ]
}

/// Has `disk` hold its operation `n` from now that `filter` selects, for `pause`, and waits until it
/// does.
async fn hold(disk: Disk, n: u64, filter: &OpFilter, pause: Duration) -> Result<(), String> {
    let nth = disk.ops(filter) + n;
    disk.pause_at(n, pause, filter.clone());
    let held = async || disk.ops(filter) >= nth;
    wait_until(CATCH_UP, "the install", held).await
}

/// The writes of an install that a disk holds, more than a small one makes.
const HELD_INSTALLS: u64 = 10;

/// How long the leader is kept from the election: more than both installs take.
const HINDERED: Duration = Duration::from_secs(120);

/// Makes a split child whose leader has all its entries from a snapshot, and none
/// in its log: it sends a snapshot to each of its followers. One misses the last
/// entries. The other holds them in its log, but no more in its database, as its
/// process was killed. Those are acknowledged: the leader and it, a majority, hold
/// them. While both followers install, `hinder` keeps the leader from the election
/// of a new one.
async fn elect_while_both_followers_install(hinder: impl Fn(&Cluster, usize)) -> Vec<String> {
    let cluster = Cluster::new(3, CORES);
    let parent = Coordinator::new(&cluster);
    let mut history = History::new();
    cluster.start_all().await.expect("the servers start");
    let leader = parent.elect_and_add_followers().await;
    let split = Split::new(&parent, once(0..=u32::MAX));
    let child = split.child(0);
    let followers = match seed_child(&cluster, &parent, &split, leader, &mut history).await {
        Ok(followers) => followers,
        Err(failure) => return vec![failure],
    };

    let installs = installs_of(child.shard());
    let before = followers.map(|i| cluster.disk(i).ops(&installs));
    for i in followers {
        for n in 1..=HELD_INSTALLS {
            let disk = cluster.disk(i);
            disk.pause_at(n, HELD_INSTALL, installs.clone());
        }
    }
    net::heal_all();
    let installing = async || {
        let mut started = followers.iter().zip(before);
        started.all(|(i, before)| cluster.disk(*i).ops(&installs) > before)
    };
    if let Err(failure) = wait_until(CATCH_UP, "both installs", installing).await {
        return vec![failure];
    }
    hinder(&cluster, leader);
    let heal = async {
        oxia_rt::sleep(HINDERED).await;
        net::heal_all();
        cluster.disk(leader).set_faults(DiskFaults::new());
    };
    let (elected, ()) = join(child.elect_with_retries(), heal).await;

    let client = Client::of_shard(&cluster, child.shard());
    let mut failures = check_history(&client, &history, elected).await;
    if let Err(others) = add_followers(&cluster, child, CATCH_UP).await {
        failures.extend(others);
    }
    failures.extend(settle(&cluster, child, elected).await);
    put(&client, elected, keys("after"), &mut history).await;
    failures.extend(check_members(&cluster, child, &client, CATCH_UP).await);
    let elected = child.leader().unwrap_or(elected);
    failures.extend(check_history(&client, &history, elected).await);
    failures
}

/// Writes to the parent, which `leader` leads, and splits it as
/// [`elect_while_both_followers_install`] says, for `leader` to lead the child.
/// Returns its followers, which the network cuts off from it.
async fn seed_child(
    cluster: &Cluster,
    parent: &Coordinator<'_>,
    split: &Split<'_>,
    leader: usize,
    history: &mut History,
) -> Result<[usize; 2], String> {
    let (client, child) = (Client::new(cluster), split.child(0));
    let failed = |step: &'static str| move |status| format!("{step} fails with {status}");
    let followers = [1, 2].map(|n| (leader + n) % cluster.len());
    let [lagging, restarted] = followers;
    put(&client, leader, keys("first"), history).await;
    split.reset(0).await.map_err(failed("the reset"))?;
    if child.leader() != Some(leader) {
        return Err(format!(
            "{:?} leads the child, not {leader}",
            child.leader()
        ));
    }
    let committed = parent.check_status(leader).await;
    let committed = committed.map_err(failed("the status"))?.commit_offset;
    for i in followers {
        split.observe(0, i).await.map_err(failed("the observer"))?;
        let seeded = async || {
            let status = child.check_status(i).await;
            status.is_ok_and(|status| status.commit_offset >= committed)
        };
        wait_until(CATCH_UP, "the first entries", seeded).await?;
    }

    net::partition(cluster.machine(leader), cluster.machine(lagging));
    put(&client, leader, keys("last"), history).await;
    // Its snapshot holds every entry of the parent
    let observed = split.observe(0, leader).await;
    observed.map_err(failed("the last observer"))?;
    split.cut_over().await.map_err(failed("the cutover"))?;
    net::partition(cluster.machine(leader), cluster.machine(restarted));
    cluster.kill(restarted);
    let started = cluster.start(restarted).await;
    started.expect("the killed server starts");
    // The coordinator connects to it again after a while
    let answers = async || {
        let status = child.check_status(restarted).await;
        !status.is_err_and(|status| status.code() == Code::Unavailable)
    };
    wait_until(CATCH_UP, "the killed server", answers).await?;
    split.finalize().await.map_err(failed("the last phase"))?;
    match child.check_status(restarted).await {
        Ok(status) if status.commit_offset < status.head_offset => Ok(followers),
        status => Err(format!("server {restarted} lost nothing: {status:?}")),
    }
}

/// A few keys that start with `prefix`.
fn keys(prefix: &str) -> impl Iterator<Item = String> {
    (0..10).map(move |n| format!("{prefix}-{n}"))
}

/// Puts the records of `keys` at once.
async fn put(
    client: &Client<'_>,
    leader: usize,
    keys: impl Iterator<Item = String>,
    history: &mut History,
) {
    let keys: Vec<_> = keys.collect();
    let writes = keys.iter().map(|key| -> Pin<Box<dyn Future<Output = _>>> {
        Box::pin(client.write(leader, key, b"v"))
    });
    for (key, written) in keys.iter().zip(join_all(writes.collect()).await) {
        history.record(key, b"v", &written);
    }
}

/// Waits until `leader`, of a split child, deleted the records out of its range,
/// which it writes on its own, and its followers have what it has. The next write
/// is then in the log of each member, which a snapshot leaves empty.
async fn settle(cluster: &Cluster, child: &Coordinator<'_>, leader: usize) -> Vec<String> {
    let filtered = async || {
        let status = child.check_status(leader).await;
        status.is_ok_and(|status| !status.shard_stats.split_filter_pending)
    };
    let filtered = wait_until(CATCH_UP, "the end of the filter", filtered).await;
    let mut failures: Vec<_> = filtered.err().into_iter().collect();
    let caught_up = wait_caught_up(cluster, child, CATCH_UP).await;
    failures.extend(caught_up.err().into_iter().flatten());
    failures
}

/// The writes of the files of a snapshot that a server installs for `shard`.
fn installs_of(shard: i64) -> OpFilter {
    let install_dir = install_dir(shard);
    OpFilter::any().under(install_dir).kinds([DiskOp::Write])
}

/// Scans a child on server `leader`, and checks that it has what `history` allows
/// of each key whose hash is in `range`, and no other one.
async fn check_range(
    client: &Client<'_>,
    leader: usize,
    range: &RangeInclusive<u32>,
    history: &History,
) -> Vec<String> {
    let records = match client.scan(leader).await {
        Ok(records) => records,
        Err(status) => return vec![format!("the scan of server {leader} fails with {status}")],
    };
    let key_of = |record: &GetResponse| record.key.clone().unwrap_or_default();
    let mut records: BTreeMap<_, _> = records.into_iter().map(|r| (key_of(&r), r)).collect();
    let mut failures = Vec::new();
    for key in history.keys() {
        let record = records.remove(key.as_bytes());
        if range.contains(&xxh332(key.as_bytes())) {
            failures.extend(history.check(key, record.as_ref()).err());
        } else if record.is_some() {
            failures.push(format!("server {leader} has {key:?}, out of {range:?}"));
        }
    }
    let unknown = records.keys().map(|key| key.escape_ascii().to_string());
    failures.extend(unknown.map(|key| format!("server {leader} has {key:?}, never written")));
    failures
}
