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
    ClusterStatus, DataServerIdentity, ShardMetadata, ShardStatus,
};

use super::{Call, Method};

#[cfg(test)]
#[path = "../test/coordinators/checks.rs"]
mod tests;

/// What `calls` show that the coordinators did wrong: a term of a shard is of one leadership, so of one
/// coordinator, and has one leader.
///
/// The children of a split, `split_children`, are fenced in a term of their parent, which is of whoever drives
/// the split by then.
pub(super) fn check_calls(calls: &[Call], split_children: &BTreeSet<i64>) -> Vec<String> {
    let mut failures = Vec::new();
    let mut leaderships = BTreeMap::new();
    let mut leaders = BTreeMap::new();
    for call in calls {
        let term = (call.shard, call.term);
        if matches!(call.method, Method::NewTerm | Method::BecomeLeader)
            && !split_children.contains(&call.shard)
        {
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
        }
    }
    failures
}

/// The shards that `statuses` have as children of a split.
pub(super) fn split_children(statuses: &[ClusterStatus]) -> BTreeSet<i64> {
    let shards = statuses.iter().flat_map(shards);
    let children = shards.filter(|(_, shard)| shard.is_split_child());
    children.map(|(id, _)| id).collect()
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
            if let Some(kept) = kept
                && kept.state.to_i32() < data_server.state.to_i32()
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
    if new.term == old.term
        && let (Some(leader), Some(now)) = (old.leader.as_option(), new.leader.as_option())
        && leader.name_or_default() != now.name_or_default()
    {
        let what = format!("the leader of term {} of shard {id}", new.term);
        failures.push(changed(&what, &names(&[leader]), &names(&[now])));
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
    // A second one could take the last copy of an entry with it
    if left.count() > 1 {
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
