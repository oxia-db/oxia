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

//! The changes of a server, and the assignments that its data slots then watch.

use std::path::Path;
use std::rc::Rc;
use std::task::Poll;

use oxia_async::{Watch, watch};
use oxia_db::tests::{Logs, poll_now};
use oxia_proto::io::oxia::proto::v1::{NamespaceShardsAssignment, ShardAssignment};
use oxia_proto::replication::KeySortingType;
use roble::sim::SimFs;

use super::*;
use crate::assignments::generate_assignments;

const INSTANCE: &str = "cluster-a";

/// The ctl of two data slots, and the assignments that they watch.
struct Env {
    ctl: Ctl<SimFs>,
    latest: Watch<Arc<Assignments>>,
}

impl Env {
    /// The ctl of a server bound to `instance_id`, or that no handshake has bound.
    async fn bound(instance_id: Option<&str>) -> Self {
        let manifest = Manifest::open(SimFs::new(), Path::new("db")).await.unwrap();
        if let Some(instance_id) = instance_id {
            manifest.set_instance_id(instance_id).await.unwrap();
        }
        Env::new(Some(manifest))
    }

    fn standalone() -> Self {
        Env::new(None)
    }

    fn new(manifest: Option<Manifest<SimFs>>) -> Self {
        let (assignments, latest) = watch();
        Env {
            ctl: Ctl::new(2, |_| 0, manifest, assignments),
            latest,
        }
    }

    /// The assignments that the data slots got since the last call, if any.
    fn given(&mut self) -> Option<Arc<Assignments>> {
        match poll_now(self.latest.next()) {
            Poll::Ready(assignments) => Some(assignments),
            Poll::Pending => None,
        }
    }
}

/// What a server of [`INSTANCE`] answers for a shard on `slot`.
fn on_slot(slot: u32) -> Found {
    Found::Slot {
        slot: SlotId::new(slot),
        instance_id: Some(INSTANCE.to_owned()),
    }
}

/// What a server of [`INSTANCE`] answers for a shard on no slot.
fn nowhere() -> Found {
    Found::None {
        instance_id: Some(INSTANCE.to_owned()),
    }
}

/// The assignments in which `leader` leads the shard 1, and which allow one authority.
fn assignments(leader: &str) -> ShardAssignments {
    let shard = ShardAssignment {
        shard: 1,
        leader: leader.into(),
        ..ShardAssignment::default()
    };
    let namespace = NamespaceShardsAssignment {
        assignments: vec![shard],
        ..NamespaceShardsAssignment::default()
    };
    ShardAssignments {
        namespaces: [("default".to_owned(), namespace)].into_iter().collect(),
        allowed_authorities: vec![b"oxia:6648".to_vec()],
        ..ShardAssignments::default()
    }
}

/// A new shard goes to the slot with the least load, for a call of the server's own instance, and
/// stays there: any call finds it.
#[compio::test]
async fn test_ctl_find_or_assign_shard() {
    let Env { ctl, .. } = Env::bound(Some(INSTANCE)).await;
    for (shard, slot) in [(1, 0), (2, 1), (3, 0), (1, 0)] {
        assert_eq!(ctl.find_shard(4), nowhere());
        assert_eq!(
            ctl.find_or_assign_shard(shard, Some(INSTANCE)),
            on_slot(slot)
        );
    }
    for instance_id in [None, Some("cluster-b")] {
        assert_eq!(ctl.find_or_assign_shard(4, instance_id), nowhere());
        assert_eq!(ctl.find_or_assign_shard(2, instance_id), on_slot(1));
    }
    assert_eq!(ctl.find_shard(2), on_slot(1));
    assert_eq!(ctl.find_shard(4), nowhere());
}

/// The ctl asks how many shards lead each time that it assigns a slot.
#[compio::test]
async fn test_ctl_find_or_assign_shard_by_the_leaders() {
    let leaders = Rc::new(Cell::new([0, 0]));
    let counted = Rc::clone(&leaders);
    let leaders_of = move |slot: SlotId| counted.get()[slot.index()];
    let ctl = Ctl::<SimFs>::new(2, leaders_of, None, watch().0);
    for (now, shard, slot) in [
        ([0, 0], 1, 0),
        ([1, 0], 2, 1),
        ([1, 0], 3, 1),
        ([0, 2], 4, 0),
    ] {
        leaders.set(now);
        let found = Found::Slot {
            slot: SlotId::new(slot),
            instance_id: None,
        };
        assert_eq!(ctl.find_or_assign_shard(shard, None), found);
    }
}

/// A shard leaves its slot once it is removed, which then has fewer than the others.
#[compio::test]
async fn test_ctl_remove_shard() {
    let Env { ctl, .. } = Env::bound(Some(INSTANCE)).await;
    for (shard, slot) in [(1, 0), (2, 1), (3, 0)] {
        assert_eq!(
            ctl.find_or_assign_shard(shard, Some(INSTANCE)),
            on_slot(slot)
        );
    }
    ctl.remove_shard(2);
    assert_eq!(ctl.find_shard(2), nowhere());
    for shard in [4, 5] {
        assert_eq!(ctl.find_or_assign_shard(shard, Some(INSTANCE)), on_slot(1));
    }
}

/// A handshake binds the server once. Nothing is placed before, not even for a call that names no
/// instance: a data slot must not take the server for a standalone one.
#[compio::test]
async fn test_ctl_bind() {
    let Env { ctl, .. } = Env::bound(None).await;
    assert_eq!(
        ctl.find_or_assign_shard(1, Some(INSTANCE)),
        Found::NotInitialized
    );
    assert_eq!(ctl.find_or_assign_shard(1, None), Found::NotInitialized);
    assert_eq!(ctl.find_shard(1), Found::NotInitialized);
    assert_eq!(ctl.bind(INSTANCE).await.unwrap(), Binding::Bound);
    assert_eq!(ctl.find_shard(1), nowhere());
    assert_eq!(ctl.bind(INSTANCE).await.unwrap(), Binding::AlreadyBound);
    let refused = ctl.bind("cluster-b").await.unwrap_err();
    assert!(matches!(refused, SlotError::InstanceIdMismatch { .. }));
    assert_eq!(ctl.find_or_assign_shard(1, Some(INSTANCE)), on_slot(0));
}

/// The data slots get each version whole, with what the calls look up in it.
#[compio::test]
async fn test_ctl_assign() {
    let mut env = Env::bound(None).await;
    assert!(env.given().is_none());
    for leader in ["server1", "server2"] {
        env.ctl.assign(assignments(leader)).unwrap();
        let given = env.given().unwrap();
        assert_eq!(given.leader(1), Some(leader.as_bytes()));
        assert!(given.allows("oxia:6648"));
        assert!(!given.allows("other:6648"));
        assert!(!given.is_standalone());
    }
}

/// A standalone server has no instance: its own calls, which name none, place the shards. Its
/// assignments allow any authority.
#[compio::test]
async fn test_ctl_of_a_standalone_server() {
    let mut env = Env::standalone();
    assert_eq!(env.ctl.find_shard(0), Found::None { instance_id: None });
    let found = Found::Slot {
        slot: SlotId::new(0),
        instance_id: None,
    };
    assert_eq!(env.ctl.find_or_assign_shard(0, None), found);
    assert_eq!(env.ctl.find_shard(0), found);

    let assignments = generate_assignments(1, KeySortingType::NATURAL);
    env.ctl.assign(assignments).unwrap();
    let given = env.given().unwrap();
    assert!(given.is_standalone());
    assert!(given.allows("any:6648"));
}

/// A ctl that closes answers, but places no shard and changes nothing.
#[compio::test]
async fn test_ctl_close() {
    let mut env = Env::bound(Some(INSTANCE)).await;
    assert_eq!(env.ctl.find_or_assign_shard(1, Some(INSTANCE)), on_slot(0));
    env.ctl.close();
    assert_eq!(env.ctl.find_or_assign_shard(1, Some(INSTANCE)), on_slot(0));
    assert_eq!(env.ctl.find_or_assign_shard(2, Some(INSTANCE)), nowhere());
    let refused = env.ctl.assign(assignments("server1")).unwrap_err();
    assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
    assert!(env.given().is_none());
    let refused = env.ctl.bind(INSTANCE).await.unwrap_err();
    assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
    let debug = format!("{:?}", env.ctl);
    assert!(
        debug.starts_with("Ctl { closing: true, routes: "),
        "{debug}"
    );

    // A data slot must not take this server for a standalone one
    let env = Env::bound(None).await;
    env.ctl.close();
    assert_eq!(env.ctl.find_or_assign_shard(1, None), Found::NotInitialized);
}

/// As Go, which logs the assignments only at the debug level, and never those of a standalone
/// server.
#[compio::test]
async fn test_ctl_assign_logs() {
    let env = Env::bound(Some(INSTANCE)).await;
    let standalone = Env::standalone();
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    for (level, expected) in [
        (tracing::Level::INFO, " INFO Update shard assignments.\n"),
        (
            tracing::Level::DEBUG,
            "DEBUG Update shard assignments. assignments=Assignments { leaders: \
                 {\"default\": {1: \"server1\"}}, allowed_authorities: {\"oxia:6648\"}, .. }\n",
        ),
    ] {
        let logs = Logs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_target(false)
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let _logged = tracing::subscriber::set_default(subscriber);
        standalone.ctl.assign(assignments("server1")).unwrap();
        assert_eq!(logs.text(), "");
        env.ctl.assign(assignments("server1")).unwrap();
        assert_eq!(logs.text(), expected);
    }
}
