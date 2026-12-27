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

//! The changes that the ctl slot makes to the whole server, without its thread but in one test.

use std::sync::Arc;
use std::task::Poll;

use grpc_compio::routing::SlotId;
use grpc_compio::server::Slot;
use oxia_async::{Watch, watch};
use oxia_db::tests::{Logs, poll_now};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments,
};
use oxia_proto::replication::KeySortingType;
use oxia_shard::tests::TempDir;
use oxia_sharding::generate_assignments;

use super::*;
use crate::error::SlotError;
use crate::tests::fixtures::{
    INSTANCE, Start, TestCtl, leading, new_ctl_slot, new_manifest, no_routes,
};

/// The ctl slot refuses what a coordinator still changes as the server closes: the data slots keep
/// the assignments that they have.
#[compio::test]
async fn test_ctl_slot_refuses_the_changes_once_the_server_closes() {
    let (assignments, mut latest) = watch();
    let files = TempDir::new("ctl-slot");
    let manifest = new_manifest(Start::Bound, &files.0).await.unwrap();
    let ctl = Slot::new("ctl")
        .mailbox(move |_: SlotContext| new_ctl_slot(manifest, Default::default(), assignments))
        .add_server(|slot_ctx: SlotContext<TestCtl>| async move {
            let slot = slot_ctx.local();
            slot.assign(leading("server1")).unwrap();
            slot.tasks().ctx().cancel();
            let refused = slot.assign(leading("server2")).unwrap_err();
            assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
            let refused = slot.bind(INSTANCE).await.unwrap_err();
            assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
            no_routes()
        })
        .serve();
    ctl.ready().await.unwrap();
    ctl.shutdown();
    ctl.await.unwrap();
    assert_eq!(latest.next().await.leader(1), Some(&b"server1"[..]));
    assert!(poll_now(latest.next()).is_pending());
}

/// The ctl slot of two data slots, without its thread, and the assignments that they watch.
pub(in crate::ctl) struct Env {
    pub(in crate::ctl) ctl: TestCtl,
    latest: Watch<Arc<Assignments>>,
    _files: TempDir,
}

impl Env {
    pub(in crate::ctl) async fn new(start: Start) -> Self {
        let (assignments, latest) = watch();
        let files = TempDir::new("ctl");
        let manifest = new_manifest(start, &files.0).await.unwrap();
        Env {
            ctl: new_ctl_slot(manifest, Default::default(), assignments),
            latest,
            _files: files,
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

/// The answer for a shard on `slot`.
pub(in crate::ctl) fn on_slot(slot: u32) -> Option<SlotId> {
    Some(SlotId::new(slot))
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

/// A handshake binds the server once. Nothing is placed before, not even for a call that names no
/// instance.
#[compio::test]
async fn test_ctl_bind() {
    let Env { ctl, .. } = Env::new(Start::Unbound).await;
    for instance_id in [None, Some(INSTANCE)] {
        assert_eq!(ctl.find_or_assign_shard(1, instance_id), None);
    }
    assert_eq!(ctl.bind(INSTANCE).await.unwrap(), Binding::Bound);
    assert_eq!(ctl.find_or_assign_shard(1, None), None);
    assert_eq!(ctl.bind(INSTANCE).await.unwrap(), Binding::AlreadyBound);
    let refused = ctl.bind("cluster-b").await.unwrap_err();
    assert!(matches!(refused, SlotError::InstanceIdMismatch { .. }));
    assert_eq!(ctl.find_or_assign_shard(1, Some(INSTANCE)), on_slot(0));
}

/// The data slots get each version whole, with what the calls look up in it.
#[compio::test]
async fn test_ctl_assign() {
    let mut env = Env::new(Start::Unbound).await;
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

/// A standalone server has no instance: it places its shards itself, and no call does. Its assignments
/// allow any authority.
#[compio::test]
async fn test_ctl_of_a_standalone_server() {
    let mut env = Env::new(Start::InitialShards).await;
    for instance_id in [None, Some(INSTANCE)] {
        assert_eq!(env.ctl.find_or_assign_shard(0, instance_id), None);
    }
    assert_eq!(env.ctl.routes.borrow_mut().assign(0), SlotId::new(0));
    assert_eq!(env.ctl.find_or_assign_shard(0, None), on_slot(0));

    let assignments = generate_assignments(1, KeySortingType::NATURAL);
    env.ctl.assign(assignments).unwrap();
    let given = env.given().unwrap();
    assert!(given.is_standalone());
    assert!(given.allows("any:6648"));
}

/// A server that closes says where the shards are, and changes nothing.
#[compio::test]
async fn test_ctl_close() {
    let mut env = Env::new(Start::Bound).await;
    env.ctl.assign(assignments("server1")).unwrap();
    assert_eq!(env.given().unwrap().leader(1), Some(&b"server1"[..]));
    assert_eq!(env.ctl.find_or_assign_shard(1, Some(INSTANCE)), on_slot(0));
    env.ctl.tasks().ctx().cancel();
    assert_eq!(env.ctl.find_or_assign_shard(1, None), on_slot(0));
    let refused = env.ctl.assign(assignments("server2")).unwrap_err();
    assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
    assert!(env.given().is_none());
    let refused = env.ctl.bind(INSTANCE).await.unwrap_err();
    assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
    let debug = format!("{:?}", env.ctl);
    assert!(
        debug.starts_with("CtlSlot { closing: true, routes: "),
        "{debug}"
    );

    // A data slot must not take this server for a standalone one
    let env = Env::new(Start::Unbound).await;
    env.ctl.tasks().ctx().cancel();
    assert_eq!(env.ctl.find_or_assign_shard(1, None), None);
}

/// As Go, which logs the assignments only at the debug level, and never those of a standalone
/// server.
#[compio::test]
async fn test_ctl_assign_logs() {
    let env = Env::new(Start::Bound).await;
    let standalone = Env::new(Start::InitialShards).await;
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

/// The log of a new version shows the leaders of the shards, and the
/// authorities, in order and as text.
#[test]
fn test_logged_debug() {
    let shard = |shard, leader: &str| ShardAssignment {
        shard,
        leader: leader.into(),
        ..ShardAssignment::default()
    };
    let namespace = |assignments| NamespaceShardsAssignment {
        assignments,
        ..NamespaceShardsAssignment::default()
    };
    let namespaces = [
        (
            "ns".to_owned(),
            namespace(vec![shard(3, "s3:1"), shard(2, "")]),
        ),
        (DEFAULT_NAMESPACE.to_owned(), namespace(vec![])),
    ];
    let message = ShardAssignments {
        namespaces: namespaces.into_iter().collect(),
        allowed_authorities: vec![b"b:1".to_vec(), b"a\xff:1".to_vec()],
        ..ShardAssignments::default()
    };
    assert_eq!(
        format!("{:?}", Logged(&message)),
        r#"Assignments { leaders: {"default": {}, "ns": {2: "", 3: "s3:1"}}, allowed_authorities: {"a\\xff:1", "b:1"}, .. }"#
    );
}
