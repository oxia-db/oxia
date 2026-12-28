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

use oxia_coord_balancer::{DataServerStats, NamespaceStats, ShardStats as PlannedShard};
use oxia_error::Status;

use super::*;
use crate::cluster::tests::fixtures::{Fixture, config, server, status};

const MB: u64 = 1024 * 1024;

/// The data servers `n0` and `n1`, and the shard 1 of the namespace `a`, which `n0` leads.
fn cluster() -> ClusterStats {
    let data_servers = ["n0", "n1"].map(|name| DataServerStats {
        name: name.to_owned(),
        identity: server(name),
        ..Default::default()
    });
    let shard = PlannedShard {
        ensemble: vec![0, 1],
        leader: Some(0),
        is_splittable: true,
        ..Default::default()
    };
    let namespace = NamespaceStats {
        shards: [(1, shard)].into(),
        ..Default::default()
    };
    ClusterStats {
        data_servers: data_servers.into(),
        namespaces: [("a".to_owned(), namespace)].into(),
    }
}

/// A shard is split over 1 MB or 10 operations per second, right away, and sampled every 30 s.
fn auto_split() -> AutoSplitConfig {
    AutoSplitConfig {
        enabled: true,
        max_shard_size_mb: 1,
        max_throughput_ops: 10,
        stabilization_period: "0s".to_owned(),
        cooldown_period: "0s".to_owned(),
        max_shards_per_namespace: 10,
        collection_interval: "30s".to_owned(),
        ..Default::default()
    }
}

fn sized(megabytes: u64) -> ShardStats {
    ShardStats {
        db_size_bytes: megabytes * MB,
        ..Default::default()
    }
}

/// Takes what `leader` says of the shard 1 at `now`, and returns the shard.
fn sample(
    overshoots: &mut Overshoots,
    leader: &str,
    stats: ShardStats,
    config: &AutoSplitConfig,
    now: Instant,
) -> PlannedShard {
    let leaders = [(1, leader.to_owned())].into();
    overshoots.add(&leaders, vec![(1, stats)], config, now);
    apply(overshoots, config, now)
}

fn apply(overshoots: &Overshoots, config: &AutoSplitConfig, now: Instant) -> PlannedShard {
    let mut cluster = cluster();
    overshoots.apply(&mut cluster, config, now);
    cluster.namespaces["a"].shards[&1].clone()
}

fn seconds(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

#[track_caller]
fn assert_near(value: f64, expected: f64) {
    assert!((value - expected).abs() < 0.001, "{value}");
}

#[test]
fn test_collector_sample_sets_the_overshoot() {
    let mut overshoots = Overshoots::new();
    let now = Instant::now();
    let shard = sample(&mut overshoots, "n0", sized(3), &auto_split(), now);
    assert_near(shard.overshoot, 3.0);
    assert!(shard.is_splittable);
    // The threshold itself isn't over it
    let shard = sample(&mut overshoots, "n0", sized(1), &auto_split(), now);
    assert_near(shard.overshoot, 0.0);
}

#[test]
fn test_collector_sample_waits_the_stabilization_period() {
    let mut overshoots = Overshoots::new();
    let config = AutoSplitConfig {
        stabilization_period: "1m".to_owned(),
        ..auto_split()
    };
    let now = Instant::now();
    for (after, expected) in [
        (0, 0.0),
        (30, 0.0),
        (60, 3.0),
        // A gap of more than two collection intervals starts the period over
        (180, 0.0),
    ] {
        let now = now + seconds(after);
        let shard = sample(&mut overshoots, "n0", sized(3), &config, now);
        assert_near(shard.overshoot, expected);
    }
    // So does a sample below the threshold
    for (after, size) in [(210, 1), (240, 3), (270, 3)] {
        let now = now + seconds(after);
        let shard = sample(&mut overshoots, "n0", sized(size), &config, now);
        assert_near(shard.overshoot, 0.0);
    }
}

#[test]
fn test_collector_sample_measures_the_throughput_of_a_leader() {
    let mut overshoots = Overshoots::new();
    let start = Instant::now();
    for (leader, after, operations, expected, message) in [
        ("n0", 0, 100, 0.0, "a first sample has no rate"),
        ("n0", 30, 100 + 30 * 20, 2.0, "the same leader"),
        ("n1", 60, 2000, 0.0, "a new leader has other counters"),
        ("n1", 90, 2000 + 30 * 20, 2.0, "the same leader"),
        (
            "n1",
            120,
            10,
            0.0,
            "the counters went back, after a restart",
        ),
        ("n1", 120, 10, 0.0, "two samples at the same instant"),
        ("n1", 120, 1000, 0.0, "two samples at the same instant"),
        (
            "n1",
            150,
            u64::MAX,
            u64::MAX as f64 / 300.0,
            "a data server that counts wrong",
        ),
    ] {
        let stats = ShardStats {
            read_ops_total: operations / 2,
            write_ops_total: operations - operations / 2,
            ..Default::default()
        };
        let now = start + seconds(after);
        let shard = sample(&mut overshoots, leader, stats, &auto_split(), now);
        let error = (shard.overshoot - expected).abs();
        assert!(error <= 0.001 * expected.max(1.0), "{message}: {shard:?}");
    }
    let wrong = ShardStats {
        read_ops_total: u64::MAX,
        write_ops_total: u64::MAX,
        ..Default::default()
    };
    sample(
        &mut overshoots,
        "n1",
        wrong,
        &auto_split(),
        start + seconds(180),
    );
}

/// The leader of a shard that isn't known isn't asked, and one that doesn't answer leaves no overshoot. Go's
/// TestCollectorSampleSamplesOncePerCollectionInterval too.
#[compio::test]
async fn test_collector_sample_skips_the_shards_without_stats() {
    let fixture = Fixture::new(config(&[], &[]), status(&[])).await;
    let leader = fixture.lead().await;
    let asked = fixture.server("n0");
    asked
        .get_status
        .answer(Ok(oxia_proto::replication::GetStatusResponse {
            shard_stats: sized(3).into(),
            ..Default::default()
        }));
    let config = AutoSplitConfig {
        collection_interval: "1h".to_owned(),
        ..auto_split()
    };
    let overshoot = |stats: &ClusterStats| stats.namespaces["a"].shards[&1].overshoot;
    for _ in 0..2 {
        // The second time by the same sample
        let mut stats = cluster();
        leader.set_overshoots(&mut stats, &config).await;
        assert_near(overshoot(&stats), 3.0);
    }
    assert_eq!(asked.calls(), ["GetStatus shard=1 term=0"]);

    leader.overshoots.borrow_mut().clear();
    asked.fail(Status::unavailable("gone"));
    let mut stats = cluster();
    leader.set_overshoots(&mut stats, &config).await;
    assert_near(overshoot(&stats), 0.0);
    assert_eq!(asked.calls().len(), 2);

    leader.overshoots.borrow_mut().clear();
    let mut stats = cluster();
    let namespace = stats.namespaces.get_mut("a").unwrap();
    namespace.shards.get_mut(&1).unwrap().leader = None;
    leader.set_overshoots(&mut stats, &config).await;
    assert_eq!(asked.calls().len(), 2);
    leader.close().await;
}

/// What was over the threshold in an earlier round isn't any more once its leader doesn't answer.
#[test]
fn test_collector_sample_forgets_the_shards_that_are_gone() {
    let mut overshoots = Overshoots::new();
    let (config, now) = (auto_split(), Instant::now());
    assert!(overshoots.is_due(&config, now));
    sample(&mut overshoots, "n0", sized(3), &config, now);
    assert!(!overshoots.is_due(&config, now + seconds(29)));
    let next = now + seconds(30);
    assert!(overshoots.is_due(&config, next));

    let leaders = [(1, "n0".to_owned())].into();
    overshoots.add(&leaders, vec![], &config, next);
    assert_near(apply(&overshoots, &config, next).overshoot, 0.0);
    assert_eq!(overshoots.samples.len(), 1);
    overshoots.add(&BTreeMap::new(), vec![], &config, next);
    assert!(overshoots.samples.is_empty());
}

#[test]
fn test_collector_sample_forgets_the_samples_when_disabled() {
    let mut overshoots = Overshoots::new();
    let (config, now) = (auto_split(), Instant::now());
    sample(&mut overshoots, "n0", sized(3), &config, now);
    overshoots.clear();
    assert!(overshoots.samples.is_empty());
    assert_near(apply(&overshoots, &config, now).overshoot, 0.0);
    assert!(overshoots.is_due(&config, now));
}

#[test]
fn test_collector_sample_holds_the_splits_during_the_cooldown() {
    let mut overshoots = Overshoots::new();
    let config = AutoSplitConfig {
        cooldown_period: "1m".to_owned(),
        ..auto_split()
    };
    let now = Instant::now();
    overshoots.split_started(now);
    for (after, expected) in [(30, 0.0), (60, 3.0)] {
        let now = now + seconds(after);
        let shard = sample(&mut overshoots, "n0", sized(3), &config, now);
        assert_near(shard.overshoot, expected);
    }
}

#[test]
fn test_collector_sample_keeps_the_shards_from_splitting() {
    for (name, max_shards, deleting, has_split_filter) in [
        ("namespace full", 1, 0, false),
        ("shard being deleted counts", 2, 1, false),
        ("filtering its parent", 10, 0, true),
    ] {
        let mut overshoots = Overshoots::new();
        let config = AutoSplitConfig {
            max_shards_per_namespace: max_shards,
            ..auto_split()
        };
        let stats = ShardStats {
            split_filter_pending: has_split_filter,
            ..sized(3)
        };
        let now = Instant::now();
        let leaders = [(1, "n0".to_owned())].into();
        overshoots.add(&leaders, vec![(1, stats)], &config, now);
        let mut cluster = cluster();
        cluster.namespaces.get_mut("a").unwrap().deleting_shards = deleting;
        overshoots.apply(&mut cluster, &config, now);
        assert!(!cluster.namespaces["a"].shards[&1].is_splittable, "{name}");
    }
}
