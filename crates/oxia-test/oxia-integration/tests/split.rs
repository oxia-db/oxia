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

use compio_sim::fs::{DiskOp, OpFilter};
use compio_sim::net;
use compio_sim::rand::{below, chance};
use oxia_integration::{
    Client, Cluster, Coordinator, History, Split, add_followers, check_members, install_dir, join,
    join_all, scenario, wait_caught_up, wait_until,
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
/// The seed picks one child of the two, and no server has the other, as each member
/// of a shard takes much memory here. The test of the driver splits into both.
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
