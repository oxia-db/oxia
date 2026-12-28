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

//! The phase of the replicas: they leave the removed data servers, then even out, in each namespace
//! first, then in total.

use super::blocked::obstacle;
use super::load::Load;
use super::{Change, Move, Tier};
use crate::ClusterStats;
use crate::stats::ShardRef;

#[cfg(test)]
#[path = "../test/plan/replicas.rs"]
mod tests;

/// How much a move changes the potentials of [`Tier::Drain`], [`Tier::NamespaceReplicas`] and
/// [`Tier::TotalReplicas`]: the lower, the better. It improves a tier if the first potential that changes
/// goes down, so if the score is below zeros.
type Score = [i64; 3];

/// A replica that could move.
#[derive(Debug, Clone, Copy)]
struct Replacement<'a> {
    shard: ShardRef<'a>,
    from: usize,
    to: usize,
    /// The lower, the better: its score, then whether it is the leader's, whose election would have to
    /// move the leader.
    rank: (Score, bool),
}

/// The replacements of a round: at most one of each shard, and one onto each data server, so that a round
/// doesn't pile copies onto one.
pub(super) fn replace_replicas(stats: &ClusterStats) -> Vec<Move> {
    let mut load = Load::of_replicas(stats);
    let mut shards: Vec<_> = stats.free_shards().collect();
    let mut targets: Vec<_> = stats.configured().collect();
    let mut moves = Vec::new();
    while let Some(best) = best_replacement(stats, &load, &shards, &targets) {
        load.apply(best.shard, best.from, best.to);
        shards.retain(|shard| shard.id != best.shard.id);
        targets.retain(|&target| target != best.to);
        moves.push(Move {
            namespace: best.shard.namespace_name.to_owned(),
            shard: best.shard.id,
            change: Change::ReplaceReplica {
                from: stats.data_servers[best.from].identity.clone(),
                to: stats.data_servers[best.to].identity.clone(),
            },
            tier: match best.rank.0 {
                [0, 0, _] => Tier::TotalReplicas,
                [0, ..] => Tier::NamespaceReplicas,
                _ => Tier::Drain,
            },
        });
    }
    moves
}

/// The replacement of a member of `shards` with one of `targets` that ranks best, if any improves a tier.
/// Of those that rank the same, it is the first by its shard, its place in the ensemble and its target.
fn best_replacement<'a>(
    stats: &ClusterStats,
    load: &Load<'_>,
    shards: &[ShardRef<'a>],
    targets: &[usize],
) -> Option<Replacement<'a>> {
    // The scores of a namespace and a source, which are the same for each shard
    let servers = stats.data_servers.len();
    let mut scores = vec![None; stats.namespaces.len() * servers];
    let mut best: Option<Replacement<'_>> = None;
    for &shard in shards {
        for &from in &shard.stats.ensemble {
            let is_leader = shard.stats.leader == Some(from);
            let scores = scores[shard.namespace_index * servers + from].get_or_insert_with(|| {
                best_targets(stats, load, shard.namespace_index, from, targets)
            });
            // The obstacles cost the most: only a target that would rank first is checked for them
            let found = scores
                .iter()
                .take_while(|(score, _)| best.is_none_or(|best| (*score, is_leader) < best.rank))
                .find(|(_, to)| obstacle(stats, shard, from, *to).is_none());
            if let Some(&(score, to)) = found {
                best = Some(Replacement {
                    shard,
                    from,
                    to,
                    rank: (score, is_leader),
                });
            }
        }
    }
    best
}

/// The `targets` that a replica of a namespace on `from` improves a tier by moving to, best first, with
/// their scores.
fn best_targets(
    stats: &ClusterStats,
    load: &Load<'_>,
    namespace: usize,
    from: usize,
    targets: &[usize],
) -> Vec<(Score, usize)> {
    let drain = -i64::from(stats.data_servers[from].is_removed);
    let scores = targets.iter().map(|&to| {
        let [namespace, total] = load.deltas(namespace, from, to);
        ([drain, namespace, total], to)
    });
    let mut scores: Vec<_> = scores.filter(|(score, _)| *score < [0; 3]).collect();
    scores.sort_unstable();
    scores
}
