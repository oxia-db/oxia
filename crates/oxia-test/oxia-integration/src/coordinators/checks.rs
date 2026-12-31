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

//! What the record of the coordinators has to show, whatever happened to them.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;

use oxia_proto::io::oxia::proto::v1::{
    ClusterStatus, DataServerIdentity, DataServerState, ShardMetadata, ShardStatus, SplitPhase,
};

use super::{Call, Method};

#[cfg(test)]
#[path = "../test/coordinators/checks.rs"]
mod tests;

/// What `calls` show that the coordinators did wrong: a term of a shard is of one leadership, so of one
/// coordinator, and has one leader.
///
/// The children of a split are fenced in the term of their parent, by the coordinator that began the split in
/// it. The last terms of the parents that were split, `last_terms`, have no leader, and are of whoever
/// completes the split by then.
pub(super) fn check_calls(calls: &[Call], last_terms: &BTreeSet<(i64, i64)>) -> Vec<String> {
    let mut failures = Vec::new();
    let mut leaderships = BTreeMap::new();
    let mut leaders = BTreeMap::new();
    for call in calls {
        let term = (call.shard, call.term);
        let is_last = last_terms.contains(&term);
        if matches!(call.method, Method::NewTerm | Method::BecomeLeader) && !is_last {
            let first = *leaderships.entry(term).or_insert(call.leadership);
            if first != call.leadership {
                failures.push(format!("{call:?}: the term is of the leadership {first}"));
            }
        }
        if call.method == Method::BecomeLeader {
            let first = *leaders.entry(term).or_insert(&call.data_server);
            if *first != call.data_server {
                failures.push(format!("{call:?}: {first} leads the term"));
            }
            if is_last {
                failures.push(format!("{call:?}: the shard is split"));
            }
        }
    }
    failures
}

/// The shards that `statuses` have as parents of a split past the point of no return, with their term.
pub(super) fn last_terms(statuses: &[ClusterStatus]) -> BTreeSet<(i64, i64)> {
    let shards = statuses.iter().flat_map(shards);
    let split = shards.filter(|(_, shard)| is_past_return(shard) && !shard.is_split_child());
    split.map(|(id, shard)| (id, shard.term)).collect()
}

fn is_past_return(shard: &ShardMetadata) -> bool {
    shard.split.phase_or_default() == SplitPhase::Finalize
}

/// What `statuses`, all those that were stored, in their order, show that the coordinators did wrong.
pub(super) fn check_statuses(statuses: &[ClusterStatus]) -> Vec<String> {
    let mut failures = Vec::new();
    let mut deleted = BTreeSet::new();
    for (version, pair) in statuses.windows(2).enumerate() {
        let [old, new] = pair else { continue };
        let mut fail =
            |failure: String| failures.push(format!("status {}: {failure}", version + 1));
        if old.instance_id != new.instance_id {
            fail(changed(
                "the instance id",
                &old.instance_id,
                &new.instance_id,
            ));
        }
        if new.shard_id_generator < old.shard_id_generator {
            let (old, new) = (old.shard_id_generator, new.shard_id_generator);
            fail(changed("the next shard id", &old, &new));
        }
        for (name, data_server) in &old.data_servers {
            let kept = new.data_servers.get(name);
            // One that drains can be back in the configuration before its drain ends, and runs again
            let is_back = data_server.state == DataServerState::DATA_SERVER_STATE_DRAINING
                && kept
                    .is_some_and(|kept| kept.state == DataServerState::DATA_SERVER_STATE_RUNNING);
            if let Some(kept) = kept
                && kept.state.to_i32() < data_server.state.to_i32()
                && !is_back
            {
                let what = format!("the state of {name}");
                fail(changed(&what, &data_server.state, &kept.state));
            }
        }
        let shards_now: BTreeMap<_, _> = shards(new).collect();
        for (id, shard) in shards(old) {
            match shards_now.get(&id) {
                Some(now) => check_shard(id, shard, now).into_iter().for_each(&mut fail),
                None => {
                    if shard.status != ShardStatus::Deleting {
                        fail(format!("shard {id} is gone, and wasn't being deleted"));
                    }
                    deleted.insert(id);
                }
            }
        }
        for id in shards_now.keys().filter(|id| deleted.contains(id)) {
            fail(format!("shard {id} is back, and was deleted"));
        }
        for id in shards_now
            .keys()
            .filter(|id| **id >= new.shard_id_generator)
        {
            fail(format!("shard {id} has an id that isn't given yet"));
        }
    }
    failures.extend(check_drains(statuses));
    failures
}

/// The data servers that were drained too early. Each shard that had one among its members has to have caught up
/// without it by then: until it has, that data server may have the only copy of an entry.
fn check_drains(statuses: &[ClusterStatus]) -> Vec<String> {
    let mut failures = Vec::new();
    // Each shard, with the data servers that it may need
    let mut needed: BTreeSet<(i64, &str)> = BTreeSet::new();
    let mut drained = BTreeSet::new();
    for (version, status) in statuses.iter().enumerate() {
        let shards = shards(status).filter(|(_, shard)| shard.status != ShardStatus::Deleting);
        let shards: BTreeMap<_, _> = shards.collect();
        needed.retain(|(id, _)| shards.contains_key(id));
        for (&id, shard) in &shards {
            let change = &shard.ensemble_change;
            let changing = [change.from.as_option(), change.to.as_option()];
            let members = shard.ensemble.iter().chain(changing.into_iter().flatten());
            let members: BTreeSet<_> = members.map(DataServerIdentity::name_or_default).collect();
            if shard.ensemble_caught_up {
                needed.retain(|(of, name)| *of != id || members.contains(name));
            }
            needed.extend(members.into_iter().map(|name| (id, name)));
        }
        for (name, data_server) in &status.data_servers {
            if data_server.state != DataServerState::DATA_SERVER_STATE_DRAINED {
                // One that was drained can come back later
                drained.remove(name);
            } else if drained.insert(name) {
                let early = needed.iter().filter(|(_, needed)| needed == name);
                failures.extend(early.map(|(id, _)| {
                    format!("status {version}: {name} is drained, and shard {id} hasn't caught up without it")
                }));
            }
        }
    }
    failures
}

/// What is wrong with the change of a shard from `old` to `new`.
fn check_shard(id: i64, old: &ShardMetadata, new: &ShardMetadata) -> Vec<String> {
    let mut failures = Vec::new();
    if new.term < old.term {
        failures.push(changed(
            &format!("the term of shard {id}"),
            &old.term,
            &new.term,
        ));
    }
    // Nobody leads a child of a split until it ends: the status has one that could
    if new.term == old.term
        && !old.is_split_child()
        && let (Some(leader), Some(now)) = (old.leader.as_option(), new.leader.as_option())
        && leader.name_or_default() != now.name_or_default()
    {
        let what = format!("the leader of term {} of shard {id}", new.term);
        failures.push(changed(&what, &names(&[leader]), &names(&[now])));
    }
    if is_past_return(old)
        && !is_past_return(new)
        && !old.is_split_child()
        && new.status != ShardStatus::Deleting
    {
        failures.push(format!("shard {id} was split, and is {:?}", new.status));
    }
    if old.status == ShardStatus::Deleting && new.status != ShardStatus::Deleting {
        failures.push(format!(
            "shard {id} was being deleted, and is {:?}",
            new.status
        ));
    }
    let left = old.ensemble.iter().filter(|member| {
        let mut members = new.ensemble.iter();
        members.all(|other| other.name_or_default() != member.name_or_default())
    });
    // A second one could take the last copy of an entry with it. A split that is given up only deletes its
    // children
    if left.count() > 1 && new.status != ShardStatus::Deleting {
        let members = [&old.ensemble, &new.ensemble];
        let [old, new] = members.map(|members| names(&members.iter().collect::<Vec<_>>()));
        let what = format!("more than one member of shard {id}");
        failures.push(changed(&what, &old, &new));
    }
    failures
}

fn changed(what: &str, old: &impl Debug, new: &impl Debug) -> String {
    format!("{what} changed from {old:?} to {new:?}")
}

fn names(servers: &[&DataServerIdentity]) -> Vec<String> {
    let names = servers.iter().map(|server| server.name_or_default());
    names.map(str::to_owned).collect()
}

pub(super) fn shards(status: &ClusterStatus) -> impl Iterator<Item = (i64, &ShardMetadata)> {
    let namespaces = status.namespaces.values();
    let shards = namespaces.flat_map(|namespace| &namespace.shards);
    shards.map(|(id, shard)| (*id, shard))
}
