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

use crate::assignment::ShardAssignmentsDispatcher;
use crate::controller::follow::follower_controller::FollowerController;
use crate::controller::follow::follower_controller::FollowerError;
use crate::controller::lead::leader_controller::LeaderError;
use crate::db::kvstore;
use crate::wal;
use oxia_common::constant::ProtocolError;
use oxia_proto::replication::__buffa::view::DeleteShardRequestView;
use std::path::Path;
use std::rc::Rc;

use buffa::{Message, MessageView};
use bytes::Bytes;
use http::HeaderMap;
use oxia_common::rpc::grpc::Status;
use oxia_proto::io::oxia::proto::v1::ListRequestView;
use oxia_proto::replication::{
    Append, BecomeLeaderRequest, BecomeLeaderRequestView, EntryId, KeySortingType, NewTermOptions,
    NewTermRequest, NewTermRequestView, ServingStatus, TruncateRequest, TruncateRequestView,
};
use roble::sim::SimFs;
use std::cell::Cell;
use std::future::pending;

use oxia_common::rpc::connection::TcpDialer;

use super::*;
use crate::controller::shards_director::{director_error::*, shards_director::*};
use crate::controller::statemachine::tests::write_entry;
use crate::db::kvstore::{FactoryOptions, StoreEnv};
use crate::db::read_checkpoint;
use crate::db::tests::{Logs, put, puts};
use crate::router::inbox::{Inbox, inbox};
use crate::router::method::{Port, find};
use crate::router::shards::{Shard, Shards};
use crate::router::stream::{CoreId, Open, Streams, ToCaller};
use crate::router::table::ToControl;
use crate::router::table::Update;
use crate::rpc::rpc_provider::ReplicationRpcProvider;
use crate::wal::INVALID_OFFSET;

const NAMESPACE: &str = "default";

#[test]
fn test_shards_director_routes_checkpoint_and_commit_offset_to_the_hosting_controller() {
    simulate(async |env| {
        // A shard led here, with two entries
        let led = env.shard(1);
        let leader = led.get_or_create_leader(NAMESPACE, None).await.unwrap();
        let request = NewTermRequest {
            shard: 1,
            term: 1,
            ..NewTermRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = NewTermRequestView::decode_view(&bytes).unwrap();
        leader.new_term(&view).await.unwrap();
        let request = BecomeLeaderRequest {
            shard: 1,
            term: 1,
            replication_factor: 1,
            ..BecomeLeaderRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = BecomeLeaderRequestView::decode_view(&bytes).unwrap();
        leader.become_leader(&view, pending()).await.unwrap();
        for key in ["a", "b"] {
            leader.write(puts(vec![put(key, "v")])).await.unwrap();
        }
        assert_eq!(led.commit_offset().unwrap(), 1);
        let checkpoint = led.checkpoint().await.unwrap();
        let kv = &env.director.kv_factory;
        let read = read_checkpoint(kv.env(), checkpoint.snapshot.base_path()).await;
        assert_eq!(read.unwrap().0, 1);
        checkpoint.snapshot.close().await.unwrap();
        let dir = led
            .with_database(checkpoint.generation, async |dir: &Path| dir.to_owned())
            .await
            .unwrap();
        assert_eq!(dir, kv.database_dir(NAMESPACE, 1));
        let leaders = env.director.all_leaders();
        assert_eq!(leaders.len(), 1);
        assert!(Rc::ptr_eq(&leaders[0], &leader));

        // A shard followed here, with no entry yet
        let followed = env.shard(2);
        let follower = followed
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        let request = NewTermRequest {
            shard: 2,
            term: 1,
            ..NewTermRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = NewTermRequestView::decode_view(&bytes).unwrap();
        follower.new_term(&view).await.unwrap();
        assert_eq!(followed.commit_offset().unwrap(), INVALID_OFFSET);
        let checkpoint = followed.checkpoint().await.unwrap();
        checkpoint.snapshot.close().await.unwrap();
        followed
            .with_database(checkpoint.generation, async |_: &Path| {})
            .await
            .unwrap();
        assert_eq!(env.director.all_leaders().len(), 1);

        // A shard not hosted here
        let absent = env.shard(3);
        let err = absent.commit_offset().unwrap_err();
        assert!(matches!(err, DirectorError::NotMember), "{err}");
        let err = absent.checkpoint().await.unwrap_err();
        assert!(matches!(err, DirectorError::NotMember), "{err}");
        let err = absent
            .with_database(0, async |_: &Path| {})
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::NotMember), "{err}");
        assert_eq!(
            ProtocolError::from_status(&err.into()),
            Some(ProtocolError::NodeIsNotMember)
        );

        for shard in [led, followed, absent] {
            shard.close_controller().await;
        }
    });
}

#[test]
fn test_shards_director_get_or_create_follower_after_close() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
        let err = sd.get_or_create_leader(NAMESPACE, None).await.unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_checkpoint_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd.checkpoint().await.unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_commit_offset_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd.commit_offset().unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_with_database_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd
            .with_database(0, async |_: &Path| {
                panic!("the database of a closed director was used")
            })
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_delete_shard_leader() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let leader = sd.leader().unwrap();
        leader.write(puts(vec![put("k1", "hello")])).await.unwrap();

        sd.delete_shard(&delete_request(1)).await.unwrap();
        let err = sd.leader().unwrap_err();
        assert_eq!(err, ProtocolError::ResourceUnavailable);

        // Reopen
        let sd = env.shard(1);
        let leader = sd.get_or_create_leader(NAMESPACE, None).await.unwrap();
        leader.close().await.unwrap();
    });
}

#[test]
fn test_shards_director_get_or_create_follower() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        let leader = sd.leader().unwrap();
        assert_eq!(leader.status(), ServingStatus::LEADER);
        assert_eq!(leader.term(), 2);

        // Should fail to get closed if the term is wrong
        let err = sd
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::InvalidTerm { .. }), "{err}");
        assert_eq!(leader.status(), ServingStatus::LEADER);

        // Will get closed if term is correct
        let follower = sd.get_or_create_follower(NAMESPACE, 2, None).await.unwrap();
        assert_eq!(leader.status(), ServingStatus::NOT_MEMBER);
        let again = sd.get_or_create_follower(NAMESPACE, 2, None).await.unwrap();
        assert!(Rc::ptr_eq(&again, &follower));
        assert_eq!(sd.leader().unwrap_err(), ProtocolError::NodeIsNotLeader);

        let leader = sd.get_or_create_leader(NAMESPACE, None).await.unwrap();
        assert!(matches!(
            sd.follower(),
            Err(DirectorError::ShardNotMember { .. })
        ));
        let again = sd.get_or_create_leader(NAMESPACE, None).await.unwrap();
        assert!(Rc::ptr_eq(&again, &leader));
        sd.close_controller().await;
    });
}

#[test]
fn test_shards_director_get_or_create_follower_invalid_namespace() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.get_or_create_follower(INVALID_NAMESPACE, 1, None)
            .await
            .unwrap_err();
        let err = sd.follower().unwrap_err();
        assert!(matches!(err, DirectorError::ShardNotMember { .. }), "{err}");
        sd.close_controller().await;
    });
}

#[test]
fn test_shards_director_get_or_create_leader_follower_close_error() {
    let close_failures = Cell::new(0);
    for n in 1.. {
        let failed = Cell::new(false);
        let close_failed = Cell::new(false);
        simulate_once(async |env| {
            let sd = env.shard(1);
            let follower = follow_with_entry(&sd).await;
            let ops = env.fs.ops();
            env.fs.fail_at(n);
            let result = sd.get_or_create_leader(NAMESPACE, None).await;
            env.fs.stop_failing();
            failed.set(env.fs.ops() - ops >= n);
            if let Err(DirectorError::Follower(_)) = result {
                assert!(Rc::ptr_eq(&sd.follower().unwrap(), &follower), "{n}");
                assert!(
                    matches!(sd.leader(), Err(ProtocolError::NodeIsNotLeader)),
                    "{n}"
                );
                close_failures.set(close_failures.get() + 1);
                close_failed.set(true);
            }
            sd.close_controller().await;
        });
        if !failed.get() || (close_failures.get() > 0 && !close_failed.get()) {
            break;
        }
    }
    assert!(close_failures.get() > 0);
}

#[test]
fn test_shards_director_get_or_create_follower_leader_close_error() {
    let close_failures = Cell::new(0);
    for n in 1.. {
        let failed = Cell::new(false);
        let close_failed = Cell::new(false);
        simulate_once(async |env| {
            let sd = lead(&env, 1, 2, None).await;
            let leader = sd.leader().unwrap();
            leader.write(puts(vec![put("k", "v")])).await.unwrap();
            let ops = env.fs.ops();
            env.fs.fail_at(n);
            let result = sd.get_or_create_follower(NAMESPACE, 2, None).await;
            env.fs.stop_failing();
            failed.set(env.fs.ops() - ops >= n);
            if let Err(DirectorError::Leader(_)) = result {
                assert!(Rc::ptr_eq(&sd.leader().unwrap(), &leader), "{n}");
                close_failures.set(close_failures.get() + 1);
                close_failed.set(true);
            }
            sd.close_controller().await;
        });
        if !failed.get() || (close_failures.get() > 0 && !close_failed.get()) {
            break;
        }
    }
    assert!(close_failures.get() > 0);
}

#[test]
fn test_shards_director_delete_shard_leader_error() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        let leader = sd.leader().unwrap();
        let err = sd.delete_shard(&delete_request(1)).await.unwrap_err();
        assert!(matches!(err, DirectorError::Leader(_)), "{err}");

        // The leader stays in place
        assert!(Rc::ptr_eq(&sd.leader().unwrap(), &leader));
        sd.close_controller().await;
    });
}

/// A shard without a controller deletes through a follower opened for it,
/// which refuses an older term, and the shard stays without one. A delete
/// after the shard left the table deletes again.
#[test]
fn test_shards_director_delete_shard_without_controller() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        sd.close_controller().await;

        let sd = env.shard(1);
        let err = sd.delete_shard(&delete_request(1)).await.unwrap_err();
        assert!(matches!(err, DirectorError::Follower(_)), "{err}");
        assert!(matches!(
            sd.follower(),
            Err(DirectorError::ShardNotMember { .. })
        ));

        sd.delete_shard(&delete_request(2)).await.unwrap();
        sd.delete_shard(&delete_request(2)).await.unwrap();
    });
}

/// A controller that fails to close leaves the shard closed all the same.
#[test]
fn test_shards_director_close_when_the_controller_fails_to_close() {
    for leading in [true, false] {
        for n in 1..=40 {
            simulate_once(async |env| {
                let sd = if leading {
                    let sd = lead(&env, 1, 1, None).await;
                    let leader = sd.leader().unwrap();
                    leader.write(puts(vec![put("k", "v")])).await.unwrap();
                    sd
                } else {
                    let sd = env.shard(1);
                    let follower = sd.get_or_create_follower(NAMESPACE, 1, None).await.unwrap();
                    follower
                        .new_term(&new_term_view(&new_term(1, 1)))
                        .await
                        .unwrap();
                    sd
                };
                let fs = env.fs.clone();
                fs.fail_at(n);
                sd.close_controller().await;
                fs.stop_failing();
                assert!(sd.leader().is_err());
            });
        }
    }
}

/// A follower with an entry in its log that fails to close is logged, and
/// leaves the shard closed all the same.
#[test]
fn test_shards_director_close_logs_the_follower_that_fails_to_close() {
    let mut failed = false;
    for n in 1..=20 {
        let captured = Logs::default();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_writer({
                let captured = captured.clone();
                move || captured.clone()
            })
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            simulate_once(async |env| {
                let sd = env.shard(1);
                let follower = follow_with_entry(&sd).await;
                drop(follower);

                let fs = env.fs.clone();
                fs.fail_at(n);
                sd.close_controller().await;
                fs.stop_failing();
                assert!(sd.follower().is_err());
            });
        });
        failed = captured
            .text()
            .contains("Failed to close the follower controller");
        if failed {
            break;
        }
    }
    assert!(failed);
}

#[test]
fn test_shards_director_delete_shard_follower_error() {
    simulate(async |env| {
        let sd = env.shard(1);
        let follower = sd.get_or_create_follower(NAMESPACE, 2, None).await.unwrap();
        follower
            .new_term(&new_term_view(&new_term(1, 2)))
            .await
            .unwrap();
        let err = sd.delete_shard(&delete_request(1)).await.unwrap_err();
        assert!(matches!(err, DirectorError::Follower(_)), "{err}");

        // The follower stays in place
        assert!(Rc::ptr_eq(&sd.follower().unwrap(), &follower));

        // Of the right term
        sd.delete_shard(&delete_request(2)).await.unwrap();
        assert!(matches!(sd.follower(), Err(DirectorError::Closed)));
    });
}

/// A shard that the node doesn't host is opened from its storage, to delete
/// it.
#[test]
fn test_shards_director_delete_shard_not_hosted() {
    simulate(async |env| {
        // A previous instance of the node wrote an entry in the shard
        let sd = lead(&env, 1, 1, None).await;
        let leader = sd.leader().unwrap();
        leader.write(puts(vec![put("k1", "hello")])).await.unwrap();
        sd.close_controller().await;

        let sd = env.shard(1);
        sd.delete_shard(&delete_request(1)).await.unwrap();
        assert!(matches!(sd.follower(), Err(DirectorError::Closed)));

        // The shard starts over empty
        let sd = env.shard(1);
        let leader = sd.get_or_create_leader(NAMESPACE, None).await.unwrap();
        let response = leader
            .new_term(&new_term_view(&new_term(1, 2)))
            .await
            .unwrap();
        assert_eq!(response.head_entry_id.offset, INVALID_OFFSET);
        sd.close_controller().await;
    });
}

#[test]
fn test_shards_director_delete_shard_not_hosted_invalid_namespace() {
    simulate(async |env| {
        let sd = env.shard(1);
        let request = DeleteShardRequestView {
            namespace: INVALID_NAMESPACE.as_bytes(),
            ..delete_request(1)
        };
        sd.delete_shard(&request).await.unwrap_err();
        sd.close_controller().await;
    });
}

/// The key sorting of a new term opens the store of a new shard with it.
#[test]
fn test_shards_director_get_or_create_leader_with_key_sorting() {
    for (key_sorting, expected) in [
        (KeySortingType::NATURAL, ["a/b", "aa"]),
        (KeySortingType::HIERARCHICAL, ["aa", "a/b"]),
    ] {
        simulate_once(async |env| {
            let sd = lead(&env, 1, 1, Some(key_sorting)).await;
            let leader = sd.leader().unwrap();
            leader
                .write(puts(vec![put("aa", "v"), put("a/b", "v")]))
                .await
                .unwrap();
            let request = ListRequestView {
                start_inclusive: b"a",
                end_exclusive: b"z/z/z",
                ..ListRequestView::default()
            };
            let mut keys = Vec::new();
            leader
                .list(&request, async |key: &[u8]| {
                    keys.push(String::from_utf8(key.to_vec()).unwrap());
                    Ok(())
                })
                .await
                .unwrap();
            assert_eq!(keys, expected, "{key_sorting:?}");
            sd.close_controller().await;
        });
    }
}

#[test]
fn test_shards_director_debug() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.settle().await;
        assert_eq!(sd.shard(), 1);
        assert_eq!(
            format!("{sd:?}"),
            "ShardDirector { shard: 1, closed: false, .. }"
        );
        sd.close_controller().await;
    });
}

#[test]
fn test_director_error_status() {
    let status = Status::from(DirectorError::Closed);
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceUnavailable)
    );
    let status = Status::from(DirectorError::InvalidTerm {
        term: 1,
        current: 2,
    });
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::InvalidTerm)
    );
    let status = Status::from(DirectorError::ShardNotMember { shard: 1 });
    assert_eq!(status.code(), oxia_common::rpc::grpc::Code::Unknown);
    let status = Status::from(DirectorError::Leader(LeaderError::Closed));
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceUnavailable)
    );
    let status = Status::from(DirectorError::Follower(FollowerError::Closed));
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceConflict)
    );
}

const INVALID_NAMESPACE: &str = "../invalid";

#[test]
fn test_shard_director_open_routes_each_port_to_its_server() {
    simulate(async |env| {
        let sd = env.shard(1);
        let (sender, _inbox) = inbox();
        let streams = Streams::new(CoreId(0), vec![sender]);
        let call = |path: &str, port: Port, request: Vec<u8>| {
            let head = Open {
                method: find(port, path).unwrap(),
                shard: 1,
                term: None,
                metadata: HeaderMap::new(),
                deadline: None,
            };
            let (caller, end) = streams.open_here(head, Some(Bytes::from(request)));
            Shard::open(Rc::clone(&sd), end);
            caller
        };
        let caller = call(
            "/replication.OxiaCoordination/NewTerm",
            Port::Internal,
            NewTermRequest {
                namespace: NAMESPACE.into(),
                shard: 1,
                term: 1,
                ..NewTermRequest::default()
            }
            .encode_to_vec(),
        );
        assert!(matches!(caller.next().await, ToCaller::Message(_)));
        let ToCaller::Close(status) = caller.next().await else {
            panic!("the call got a second response")
        };
        assert_eq!(status.code(), oxia_common::rpc::grpc::Code::Ok, "{status}");

        let caller = call(
            "/io.oxia.proto.v1.OxiaClient/Write",
            Port::Public,
            Vec::new(),
        );
        let ToCaller::Close(status) = caller.next().await else {
            panic!("the call got a response")
        };
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader),
            "{status}"
        );
        Shard::close(sd).await;
    });
}

fn new_term(shard: i64, term: i64) -> Vec<u8> {
    NewTermRequest {
        shard,
        term,
        ..NewTermRequest::default()
    }
    .encode_to_vec()
}

fn new_term_view(bytes: &[u8]) -> NewTermRequestView<'_> {
    NewTermRequestView::decode_view(bytes).unwrap()
}

fn delete_request(term: i64) -> DeleteShardRequestView<'static> {
    DeleteShardRequestView {
        namespace: NAMESPACE.as_bytes(),
        shard: 1,
        term,
        ..DeleteShardRequestView::default()
    }
}

/// The director of `shard`, whose leader leads `term` alone, with the store
/// of `key_sorting`.
async fn follow_with_entry(sd: &Sd) -> Rc<FollowerController<SimFs>> {
    let follower = sd.get_or_create_follower(NAMESPACE, 1, None).await.unwrap();
    follower
        .new_term(&new_term_view(&new_term(1, 1)))
        .await
        .unwrap();
    let truncate = TruncateRequest {
        shard: 1,
        term: 1,
        head_entry_id: EntryId {
            term: 1,
            offset: INVALID_OFFSET,
            ..EntryId::default()
        }
        .into(),
        ..TruncateRequest::default()
    }
    .encode_to_vec();
    let truncate = TruncateRequestView::decode_view(&truncate).unwrap();
    follower.truncate(&truncate).await.unwrap();
    let (sender, _inbox) = inbox();
    let streams = Streams::new(CoreId(0), vec![sender]);
    let head = Open {
        method: find(Port::Internal, "/replication.OxiaLogReplication/Replicate").unwrap(),
        shard: 1,
        term: Some(1),
        metadata: HeaderMap::new(),
        deadline: None,
    };
    let (caller, end) = streams.open_here(head, None);
    let replicating = {
        let follower = Rc::clone(&follower);
        sd.runtime()
            .spawn(async move { follower.append_entries(end, 1).await })
    };
    let mut entry = write_entry(0, puts(vec![put("k", "v")]));
    entry.term = 1;
    let append = Append {
        term: 1,
        entry: entry.into(),
        commit_offset: INVALID_OFFSET,
        ..Append::default()
    };
    caller.credit().await;
    caller.send(Bytes::from(append.encode_to_vec()));
    assert!(matches!(caller.next().await, ToCaller::Message(_)));
    drop(caller);
    let _ = replicating.await;
    follower
}

async fn lead(env: &Env, shard: i64, term: i64, key_sorting: Option<KeySortingType>) -> Rc<Sd> {
    let sd = env.shard(shard);
    let options = NewTermOptions {
        key_sorting: key_sorting.unwrap_or_default().into(),
        enable_notifications: true,
        ..NewTermOptions::default()
    };
    let request = NewTermRequest {
        shard,
        term,
        options: options.into(),
        ..NewTermRequest::default()
    };
    let bytes = request.encode_to_vec();
    let view = NewTermRequestView::decode_view(&bytes).unwrap();
    let leader = sd
        .get_or_create_leader(NAMESPACE, view.options.as_option())
        .await
        .unwrap();
    leader.new_term(&view).await.unwrap();
    let request = BecomeLeaderRequest {
        shard,
        term,
        replication_factor: 1,
        ..BecomeLeaderRequest::default()
    };
    let bytes = request.encode_to_vec();
    let view = BecomeLeaderRequestView::decode_view(&bytes).unwrap();
    leader.become_leader(&view, pending()).await.unwrap();
    sd
}

pub(crate) type Sd = ShardDirector<SimFs, ReplicationRpcProvider>;

pub(crate) struct Env {
    pub(crate) fs: SimFs,
    pub(crate) shards: Rc<Shards<Sd>>,
    pub(crate) director: Rc<ShardsDirector<SimFs, ReplicationRpcProvider>>,
    pub(crate) assignments: Rc<ShardAssignmentsDispatcher>,
    _inbox: Inbox<ToControl>,
}

impl Env {
    /// The director of `shard`, which the core runs.
    pub(crate) fn shard(&self, shard: i64) -> Rc<Sd> {
        self.shards.take(Update::Added {
            shard,
            core: CoreId(1),
        });
        self.shards.running(shard).unwrap()
    }
}

/// Runs `test` through [`dst::test`](oxia_runtime::dst::test), on the director
/// of a core.
pub(crate) fn simulate(test: impl AsyncFn(Env) + Sync) {
    let test = &test;
    crate::tests::dst_test(|runtime| async move { test(Env::new(runtime)).await });
}

/// Runs `test` once, as [`dst::run`](oxia_runtime::dst::run) does, for a test
/// that keeps what it finds across runs.
pub(crate) fn simulate_once(test: impl AsyncFnOnce(Env)) {
    crate::tests::logged(|| {
        oxia_runtime::dst::run(async move |runtime| test(Env::new(runtime)).await)
    });
}

impl Env {
    /// The director of a core, on a new simulated filesystem.
    fn new(runtime: Runtime) -> Self {
        let fs = SimFs::new();
        let kv = Rc::new(kvstore::Factory::new(
            StoreEnv::new(fs.clone(), runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        ));
        let wal = wal::Factory::new(
            fs.clone(),
            runtime.clone(),
            wal::FactoryOptions {
                base_dir: "wal".into(),
                ..wal::FactoryOptions::default()
            },
        );
        let assignments = Rc::new(ShardAssignmentsDispatcher::new());
        let rpc =
            ReplicationRpcProvider::new(runtime.clone(), None, Rc::new(TcpDialer), String::new);
        let director = ShardsDirector::new(runtime, kv, wal, rpc, Rc::clone(&assignments));
        let (control, _inbox) = inbox();
        let shards = Shards::new(CoreId(1), control, {
            let director = Rc::clone(&director);
            move |shard, entry| director.new_shard(shard, entry)
        });
        Env {
            fs,
            shards,
            director,
            assignments,
            _inbox,
        }
    }
}
