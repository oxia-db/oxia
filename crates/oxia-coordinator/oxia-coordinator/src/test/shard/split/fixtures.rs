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

use std::rc::Rc;
use std::time::Duration;

use oxia_coord_metadata::Outcome;
use oxia_proto::io::oxia::proto::v1::{
    HashRange, ShardMetadata, ShardStatus, SplitMetadata, SplitPhase,
};
use oxia_proto::replication::{FreezeShardResponse, ServingStatus};

use crate::rpc::tests::new_term_response;
use crate::shard::split::step::{Split, split_of};
use crate::shard::tests::fixtures::*;

/// The term of the parent, [`SHARD`], which `s1` leads.
pub(crate) const TERM: i64 = 5;

pub(crate) const LEFT: i64 = 6;
pub(crate) const RIGHT: i64 = 7;

/// The members of the parent, and those of each child.
pub(crate) const PARENT: [&str; 3] = ["s1", "s2", "s3"];
pub(crate) const LEFT_MEMBERS: [&str; 3] = ["l1", "l2", "l3"];
pub(crate) const RIGHT_MEMBERS: [&str; 3] = ["r1", "r2", "r3"];
pub(crate) const CHILDREN: [&str; 6] = ["l1", "l2", "l3", "r1", "r2", "r3"];

/// The split of [`SHARD`] at the hash 500 as it is stored in `phase`.
pub(crate) fn split_in(phase: SplitPhase) -> Split {
    let is_observed = phase != SplitPhase::Bootstrap;
    let split = SplitMetadata {
        phase: phase.into(),
        split_point: 500,
        ..Default::default()
    };
    let mut parent = ShardMetadata {
        int32_hash_range: hash_range(0, 1000).into(),
        split: SplitMetadata {
            child_shard_ids: vec![LEFT, RIGHT],
            ..split.clone()
        }
        .into(),
        ..steady_shard(TERM, &PARENT)
    };
    if is_observed {
        let split = parent.split.get_or_insert_default();
        split.parent_term_at_bootstrap = TERM;
        split.child_leaders_at_bootstrap = [
            (LEFT, server("l1").internal),
            (RIGHT, server("r1").internal),
        ]
        .into();
    }
    if phase == SplitPhase::Finalize {
        parent.term = TERM + 1;
        parent.leader = None.into();
        parent.status = ShardStatus::Election.into();
    }
    let child = |members: &[&str], range: HashRange| ShardMetadata {
        status: ShardStatus::SteadyState.into(),
        term: if is_observed { TERM } else { -1 },
        leader: is_observed.then(|| server(members[0])).into(),
        ensemble: servers(members),
        int32_hash_range: range.into(),
        split: SplitMetadata {
            parent_shard_id: SHARD,
            ..split.clone()
        }
        .into(),
        ..Default::default()
    };
    Split {
        parent,
        children: vec![
            (LEFT, child(&LEFT_MEMBERS, hash_range(0, 500))),
            (RIGHT, child(&RIGHT_MEMBERS, hash_range(501, 1000))),
        ],
    }
}

pub(crate) fn hash_range(min: u32, max: u32) -> HashRange {
    HashRange {
        min,
        max,
        ..Default::default()
    }
}

/// The cluster whose status has `split`.
pub(crate) async fn cluster_of(split: &Split) -> Cluster {
    let parent = (SHARD, split.parent.clone());
    Cluster::with_shards(split.children.iter().cloned().chain([parent])).await
}

/// As [`idle_with_round`], with a round that no test waits for.
pub(crate) async fn idle_in(phase: SplitPhase) -> (Cluster, Rc<TestController>, Split) {
    idle_with_round(phase, Duration::from_secs(10)).await
}

/// The cluster of [`split_in`], with a controller of the parent that does nothing by itself, for a test to
/// call a step of, whose rounds last for `round`.
pub(crate) async fn idle_with_round(
    phase: SplitPhase,
    round: Duration,
) -> (Cluster, Rc<TestController>, Split) {
    let mut cluster = Cluster::with_shards([]).await;
    cluster.periods.split_round = round;
    // It finds no shard as it starts
    let controller = cluster.controller();
    settled(&controller).await;
    let split = split_in(phase);
    cluster.store_split(&split).await;
    (cluster, controller, split)
}

impl Cluster {
    /// Stores the shards of `split`, as another part of the coordinator does.
    pub(in crate::shard::split) async fn store_split(&self, split: &Split) {
        let stored = self
            .metadata
            .patch_namespace_status(NAMESPACE, |namespace| {
                namespace.shards.extend(split.children.iter().cloned());
                namespace.shards.insert(SHARD, split.parent.clone());
                Outcome::Changed(())
            });
        stored.await.unwrap();
    }

    /// The split that is stored.
    pub(in crate::shard::split) async fn split(&self) -> Split {
        let status = self.metadata.status().await.unwrap();
        split_of(&status.namespaces[NAMESPACE], SHARD).expect("the split is stored")
    }

    /// Each of `names` lets the next copy that it's asked to be emptied.
    pub(crate) fn empties(&self, names: &[&str]) {
        for name in names {
            self.get(name).delete_shard.answer(Ok(Default::default()));
            let empty = new_term_response(-1, -1);
            self.get(name).new_term.answer(Ok(empty));
        }
    }

    /// `leader` takes `count` observers.
    pub(crate) fn takes_observers(&self, leader: &str, count: usize) {
        for _ in 0..count {
            self.get(leader).add_follower.answer(Ok(Default::default()));
        }
    }

    /// `leader` ends the streams of `count` observers.
    pub(crate) fn ends_observers(&self, leader: &str, count: usize) {
        for _ in 0..count {
            let ended = Ok(Default::default());
            self.get(leader).remove_observer.answer(ended);
        }
    }

    /// `leader` is frozen by the next call, after the entry `offset`.
    pub(crate) fn freezes(&self, leader: &str, offset: i64) {
        self.get(leader)
            .freeze_shard
            .answer(Ok(FreezeShardResponse {
                head_offset: offset,
                ..Default::default()
            }));
    }

    /// Each of `names` says that it has applied the entries up to `offset`, once.
    pub(crate) fn apply(&self, names: &[&str], offset: i64) {
        for name in names {
            self.follows(name, TERM, offset);
        }
    }

    /// The shards and the terms of the calls `method` to `name`, in their order.
    pub(crate) fn calls_of(&self, name: &str, method: &str) -> Vec<String> {
        let calls = self.get(name).calls();
        calls
            .into_iter()
            .filter_map(|call| Some(call.strip_prefix(method)?.trim().to_owned()))
            .collect()
    }
}

impl Cluster {
    /// The members of the parent serve it as it is stored, for a controller that starts.
    pub(crate) fn serves_parent(&self) {
        self.answers_status("s1", TERM, ServingStatus::LEADER, 105);
        self.apply(&["s2", "s3"], 105);
    }

    /// The data servers answer all that the split asks for from `phase` on, whichever member leads the parent.
    pub(crate) fn serves_split_from(&self, phase: SplitPhase) {
        if phase == SplitPhase::Bootstrap {
            self.empties(&CHILDREN);
            for name in PARENT {
                self.takes_observers(name, 6);
            }
        }
        if matches!(phase, SplitPhase::Bootstrap | SplitPhase::CatchUp) {
            self.apply(&PARENT, 105);
            self.apply(&CHILDREN, 105);
        }
        if phase != SplitPhase::Finalize {
            for name in PARENT {
                self.freezes(name, 107);
            }
            self.apply(&CHILDREN, 107);
        }
        for name in PARENT {
            self.fences(name, TERM, 107);
            self.get(name).delete_shard.answer(Ok(Default::default()));
        }
    }

    /// Any member of the parent can be elected, once.
    pub(crate) fn elects_parent(&self) {
        for name in PARENT {
            self.fences(name, TERM, 105);
            self.leads(name);
        }
    }

    /// Waits until the split has ended, with the children in the place of the parent, which is deleted.
    pub(crate) async fn wait_for_completion(&self) {
        eventually(|| *self.owner.deleted.borrow() == [SHARD]).await;
        assert_eq!(self.find(SHARD).await, None);
        let ended = self.owner.ended.borrow();
        assert_eq!(ended.len(), 1);
        assert_eq!(ended[0].shards[&SHARD].status, ShardStatus::Deleting);
        for id in [LEFT, RIGHT] {
            let child = &ended[0].shards[&id];
            assert_eq!(child.status, ShardStatus::Election);
            assert!(!child.split.is_set());
        }
    }

    /// Waits until the split was given up, and returns the parent, which goes on.
    pub(crate) async fn wait_for_abort(&self) -> ShardMetadata {
        eventually(|| !self.owner.ended.borrow().is_empty()).await;
        let ended = self.owner.ended.borrow();
        for (id, shard) in &ended[0].shards {
            assert!(!shard.split.is_set());
            assert_eq!(*id != SHARD, shard.status == ShardStatus::Deleting, "{id}");
        }
        ended[0].shards[&SHARD].clone()
    }
}
