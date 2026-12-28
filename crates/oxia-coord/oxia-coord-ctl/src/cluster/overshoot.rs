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

//! How far the shards are over the threshold of the automatic splits, as `scheduler/collector` in Go.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use futures_util::{StreamExt, stream};
use oxia_coord_balancer::ClusterStats;
use oxia_coord_metadata::MetadataProvider;
use oxia_metrics::{Counter, Unit, new_counter};
use oxia_proto::io::oxia::proto::v1::AutoSplitConfig;
use oxia_proto::replication::{GetStatusRequest, ShardStats};
use tracing::debug;

use super::Cluster;
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/cluster/overshoot.rs"]
mod tests;

/// For the stats of a shard, from its leader.
const STATS_TIMEOUT: Duration = Duration::from_secs(5);

/// How many leaders are asked at once.
const STATS_CALLS: usize = 16;

const MEGABYTE: f64 = 1024.0 * 1024.0;

/// What the leaders of the shards said of them last, as Go's `Collector`.
///
/// The operations of a shard are counted since its leader started: their rate is measured between two samples
/// of the same leader.
#[derive(Debug)]
pub(super) struct Overshoots {
    samples: BTreeMap<i64, Sample>,
    /// The time of the last samples.
    sampled: Option<Instant>,
    /// The time of the last split that a round started: the next one waits for the cooldown.
    last_split: Option<Instant>,
    evaluations: Counter,
    splits: Counter,
}

#[derive(Debug)]
struct Sample {
    /// The data server that it comes from.
    leader: String,
    at: Instant,
    operations: u64,
    /// Since when the shard is over the threshold.
    exceeding_since: Option<Instant>,
    /// How many times over the threshold it is, or 0 until it has been for the stabilization period.
    overshoot: f64,
    /// Whether it still has records of the other child of its split.
    has_split_filter: bool,
}

impl Overshoots {
    pub(super) fn new() -> Self {
        Overshoots {
            samples: BTreeMap::new(),
            sampled: None,
            last_split: None,
            evaluations: new_counter(
                "oxia_coordinator_autosplit_evaluations_count",
                "Number of threshold evaluation cycles",
                Unit::NONE,
                &[],
            ),
            splits: new_counter(
                "oxia_coordinator_autosplit_splits_initiated_count",
                "Auto-splits started",
                Unit::NONE,
                &[],
            ),
        }
    }

    /// Forgets the samples, as the automatic splits are disabled: they start over once enabled again.
    pub(super) fn clear(&mut self) {
        self.samples.clear();
        self.sampled = None;
    }

    /// A round started a split at `now`.
    pub(super) fn split_started(&mut self, now: Instant) {
        self.last_split = Some(now);
        self.splits.inc();
    }

    /// Whether the interval has passed since the last samples.
    fn is_due(&self, config: &AutoSplitConfig, now: Instant) -> bool {
        self.sampled.is_none_or(|sampled| {
            now.duration_since(sampled) >= config.collection_interval_or_default()
        })
    }

    /// Takes the stats of the shards of `leaders` at `now`, by the name of the leader that said them. The
    /// others are gone, or didn't answer.
    fn add(
        &mut self,
        leaders: &BTreeMap<i64, String>,
        shards: Vec<(i64, ShardStats)>,
        config: &AutoSplitConfig,
        now: Instant,
    ) {
        self.sampled = Some(now);
        self.evaluations.inc();
        self.samples.retain(|id, _| leaders.contains_key(id));
        for (id, stats) in shards {
            // After a gap, nothing tells what the shard was meanwhile
            let recent = 2 * config.collection_interval_or_default();
            let last = self.samples.remove(&id);
            let last = last.filter(|last| now.duration_since(last.at) <= recent);
            let sample = Sample::new(last, &leaders[&id], &stats, config, now);
            self.samples.insert(id, sample);
        }
    }

    /// Sets on `stats` how far each shard is over the threshold, unless the last split was a short while
    /// before `now`, and which ones can't be split yet.
    fn apply(&self, stats: &mut ClusterStats, config: &AutoSplitConfig, now: Instant) {
        let cooldown = config.cooldown_period_or_default();
        let last_split = self.last_split;
        let is_cooling = last_split.is_some_and(|split| now.duration_since(split) < cooldown);
        for namespace in stats.namespaces.values_mut() {
            // One that is being deleted counts until it is gone
            let shards = namespace.shards.len() + namespace.deleting_shards;
            let is_full = shards >= config.max_shards_per_namespace_or_default() as usize;
            for (id, shard) in &mut namespace.shards {
                // One of an earlier round is of a shard whose leader hasn't answered since
                let sample = self.samples.get(id);
                let sample = sample.filter(|sample| Some(sample.at) == self.sampled);
                if is_full || sample.is_some_and(|sample| sample.has_split_filter) {
                    shard.is_splittable = false;
                }
                if !is_cooling {
                    shard.overshoot = sample.map_or(0.0, |sample| sample.overshoot);
                }
            }
        }
    }
}

impl Sample {
    /// What `leader` says of a shard at `now`, where `last` is what was said before.
    fn new(
        last: Option<Sample>,
        leader: &str,
        stats: &ShardStats,
        config: &AutoSplitConfig,
        now: Instant,
    ) -> Self {
        let operations = stats.read_ops_total.saturating_add(stats.write_ops_total);
        let throughput = match &last {
            // It counts from 0 again after a restart
            Some(last)
                if last.leader == leader && last.operations <= operations && last.at < now =>
            {
                let elapsed = now.duration_since(last.at).as_secs_f64();
                (operations - last.operations) as f64 / elapsed
            }
            _ => 0.0,
        };
        let size = stats.db_size_bytes as f64 / MEGABYTE;
        let overshoot = f64::max(
            size / f64::from(config.max_shard_size_mb_or_default()),
            throughput / f64::from(config.max_throughput_ops_or_default()),
        );
        let exceeding_since = last.and_then(|last| last.exceeding_since).unwrap_or(now);
        let exceeding_since = (overshoot > 1.0).then_some(exceeding_since);
        let is_stable = exceeding_since.is_some_and(|since| {
            now.duration_since(since) >= config.stabilization_period_or_default()
        });
        Sample {
            leader: leader.to_owned(),
            at: now,
            operations,
            exceeding_since,
            overshoot: if is_stable { overshoot } else { 0.0 },
            has_split_filter: stats.split_filter_pending,
        }
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> Cluster<P, C> {
    /// Sets on `stats` how far the shards are over the threshold of `config`, as Go's `Sample`. It asks their
    /// leaders, once per collection interval.
    pub(super) async fn set_overshoots(&self, stats: &mut ClusterStats, config: &AutoSplitConfig) {
        let now = Instant::now();
        if self.overshoots.borrow().is_due(config, now) {
            let shards = stats.namespaces.values().flat_map(|n| &n.shards);
            let leaders = shards
                .filter_map(|(id, shard)| Some((*id, &stats.data_servers[shard.leader?].identity)));
            let leaders: Vec<_> = leaders.collect();
            let sampled = leaders.iter().map(async |(id, leader)| {
                let request = GetStatusRequest {
                    shard: *id,
                    ..Default::default()
                };
                let answer = self.provider.get_status(leader, &request);
                match oxia_rt::timeout(STATS_TIMEOUT, answer).await {
                    Ok(Ok(status)) => Some((*id, (*status.shard_stats).clone())),
                    failed => {
                        debug!(shard = id, ?failed, "Failed to read the stats of the shard");
                        None
                    }
                }
            });
            let sampled = stream::iter(sampled).buffer_unordered(STATS_CALLS);
            let sampled = sampled.filter_map(async |sample| sample).collect().await;
            let names = leaders
                .iter()
                .map(|(id, leader)| (*id, leader.name_or_default().to_owned()));
            let mut overshoots = self.overshoots.borrow_mut();
            overshoots.add(&names.collect(), sampled, config, now);
        }
        self.overshoots.borrow().apply(stats, config, now);
    }
}
