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

//! The phase of the leaders: they even out, in each namespace first, then in total.

use super::leader_path::shortest_path;
use super::load::Load;
use super::{Change, Move, Tier};
use crate::ClusterStats;
use crate::stats::ShardRef;

#[cfg(test)]
#[path = "../test/plan/leaders.rs"]
mod tests;

/// A leadership that could move, from the leader of a shard to another member.
#[derive(Debug, Clone, Copy)]
pub(super) struct Transfer<'a> {
    pub(super) shard: ShardRef<'a>,
    pub(super) from: usize,
    pub(super) to: usize,
}

/// The transfers of a round: at most one of each shard, and one onto each data server, so that a round
/// doesn't pile leaders onto one.
pub(super) fn transfer_leaders(stats: &ClusterStats) -> Vec<Move> {
    let mut load = Load::of_leaders(stats);
    let mut transfers = possible_transfers(stats);
    let mut moves = Vec::new();
    while let Some((picked, tier)) =
        best_transfer(&load, &transfers).or_else(|| shortest_path(stats, &load, &transfers))
    {
        for Transfer { shard, from, to } in picked {
            load.apply(shard, from, to);
            transfers.retain(|transfer| transfer.shard.id != shard.id && transfer.to != to);
            moves.push(Move {
                namespace: shard.namespace_name.to_owned(),
                shard: shard.id,
                change: Change::TransferLeader {
                    from: stats.data_servers[from].identity.clone(),
                    to: stats.data_servers[to].identity.clone(),
                },
                tier,
            });
        }
    }
    moves
}

/// The transfers that nothing keeps from being made, by their shards and their places in the ensemble.
///
/// The election needs every member, so none is down. And a removed data server neither gets a leader nor
/// passes its own one on: it goes with the replica that has to move.
///
/// One that was down until recently takes no leader either. If it failed its health checks under load, it
/// would get that load back with its leaders, and fail again. It keeps those that it has, and takes replicas.
///
/// The leader of a shard stays while a member catches up: only a member that has every entry can be elected,
/// and the election would stop the copy to one that hasn't, which then starts over. It also stays for a while
/// after a transfer that failed, or each round would elect again.
fn possible_transfers(stats: &ClusterStats) -> Vec<Transfer<'_>> {
    let mut transfers = Vec::new();
    for shard in stats.free_shards() {
        if shard.stats.is_catching_up || shard.stats.is_quarantined {
            continue;
        }
        let mut members = shard.stats.ensemble.iter();
        let Some(from) = shard.stats.leader else {
            continue;
        };
        if stats.data_servers[from].is_removed || members.any(|&of| stats.data_servers[of].is_down)
        {
            continue;
        }
        for &to in &shard.stats.ensemble {
            let target = &stats.data_servers[to];
            if to != from && !target.is_removed && !target.is_recovering {
                transfers.push(Transfer { shard, from, to });
            }
        }
    }
    transfers
}

/// The one of `transfers` that improves a tier the most, if any does. Of those that do as much, it is the
/// first.
fn best_transfer<'a>(
    load: &Load<'_>,
    transfers: &[Transfer<'a>],
) -> Option<(Vec<Transfer<'a>>, Tier)> {
    let deltas = |of: &Transfer<'_>| load.deltas(of.shard.namespace_index, of.from, of.to);
    let best = transfers.iter().min_by_key(|transfer| deltas(transfer))?;
    let tier = match deltas(best) {
        [0, total] if total < 0 => Tier::TotalLeaders,
        [namespace, _] if namespace < 0 => Tier::NamespaceLeaders,
        _ => return None,
    };
    Some((vec![*best], tier))
}
