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

use std::time::Duration;

use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::{ShardMetadata, ShardStatus, SplitMetadata};
use oxia_proto::replication::DeleteShardResponse;

use super::*;
use crate::shard::tests::fixtures::*;

fn deleting(shard: ShardMetadata) -> ShardMetadata {
    ShardMetadata {
        status: ShardStatus::Deleting.into(),
        ..shard
    }
}

/// Each of `names` deletes the next shard that it's asked to.
fn delete_from(cluster: &Cluster, names: &[&str]) {
    for name in names {
        cluster
            .get(name)
            .delete_shard
            .answer(Ok(DeleteShardResponse::default()));
    }
}

/// The shards that were asked for, with their terms, on `name`.
fn deletions(cluster: &Cluster, name: &str) -> Vec<(i64, i64)> {
    let requests = cluster.get(name).delete_shard.take_requests();
    requests
        .into_iter()
        .map(|request| (request.shard, request.term))
        .collect()
}

async fn wait_for_deletion(cluster: &Cluster) {
    eventually(|| cluster.owner.deleted.borrow().last() == Some(&SHARD)).await;
}

/// The status can't be deleted, then can: the shard is deleted from its members again, and the owner hears of it
/// once.
#[compio::test]
async fn test_controller_delete_retries_status_deletion() {
    let cluster = Cluster::new(deleting(steady_shard(1, &["s1"]))).await;
    cluster.faults.stores.set(1);
    delete_from(&cluster, &["s1", "s1"]);
    let controller = cluster.controller();
    controller.delete();
    wait_for_deletion(&cluster).await;
    assert_eq!(deletions(&cluster, "s1"), [(SHARD, 1), (SHARD, 1)]);
    assert_eq!(cluster.find(SHARD).await, None);
    oxia_rt::sleep(2 * cluster.periods.retry).await;
    controller.close().await;
    assert_eq!(*cluster.owner.deleted.borrow(), [SHARD]);
}

/// The status is deleted, and the answer is lost: the next try finds no shard, and ends the deletion.
#[compio::test]
async fn test_controller_delete_completes_applied_status_deletion() {
    let cluster = Cluster::new(deleting(steady_shard(1, &["s1"]))).await;
    cluster.faults.stores.set(1);
    cluster.faults.is_applied.set(true);
    delete_from(&cluster, &["s1"]);
    let controller = cluster.controller();
    wait_for_deletion(&cluster).await;
    assert_eq!(deletions(&cluster, "s1"), [(SHARD, 1)]);
    controller.close().await;
}

/// The status can't be read: the deletion waits.
#[compio::test]
async fn test_controller_delete_shard_returns_shard_status_load_error() {
    let cluster = Cluster::new(deleting(steady_shard(1, &["s1"]))).await;
    let controller = cluster.controller();
    let mut turn = controller.turn().await.unwrap();
    cluster.fail_loads(1).await;
    let error = controller.delete_shard(&mut turn).await.unwrap_err();
    assert!(error.to_string().contains("load failure"), "{error}");
    assert!(cluster.owner.deleted.borrow().is_empty());
    drop(turn);
    controller.close().await;
}

/// The copies of the member that a pending change removes, and of those that left before, are deleted too. One that
/// fails there keeps its copy, and doesn't hold up the deletion.
#[compio::test]
async fn test_controller_delete_deletes_retained_and_pending_copies() {
    let cluster = Cluster::new(deleting(ShardMetadata {
        ensemble_change: change("s2", "s1").into(),
        pending_delete_shard_nodes: servers(&["s3", "s4"]),
        ..steady_shard(1, &["s1"])
    }))
    .await;
    delete_from(&cluster, &["s1", "s3"]);
    for name in ["s2", "s4"] {
        cluster.get(name).delete_shard.answer(Err(unreachable()));
    }
    let controller = cluster.controller();
    wait_for_deletion(&cluster).await;
    for name in ["s1", "s2", "s3", "s4"] {
        assert_eq!(deletions(&cluster, name), [(SHARD, 1)], "{name}");
    }
    assert_eq!(cluster.find(SHARD).await, None);
    controller.close().await;
}

/// A member that doesn't answer holds up the deletion, which tries again until it does.
#[compio::test]
async fn test_controller_delete_waits_for_every_member() {
    let cluster = Cluster::new(deleting(steady_shard(1, &["s1", "s2"]))).await;
    delete_from(&cluster, &["s1", "s1", "s2"]);
    cluster.get("s2").fail(unreachable());
    let controller = cluster.controller();
    cluster.get("s2").delete_shard.expect(SHARD, 1).await;
    assert_eq!(cluster.shard().await.status, ShardStatus::Deleting);
    cluster.get("s2").recover();
    delete_from(&cluster, &["s1"; 5]);
    wait_for_deletion(&cluster).await;
    assert_eq!(cluster.find(SHARD).await, None);
    controller.close().await;
}

/// The leader is deleted before the others: its stream to a member that has deleted the shard opens again, and creates
/// an empty copy there, which nothing deletes any more.
#[compio::test]
async fn test_controller_delete_deletes_the_leader_first() {
    let cluster = Cluster::new(deleting(ShardMetadata {
        leader: server("s2").into(),
        ..steady_shard(1, &["s1", "s2", "s3"])
    }))
    .await;
    let controller = cluster.controller();
    cluster.get("s2").delete_shard.expect(SHARD, 1).await;
    for name in ["s1", "s3"] {
        assert_eq!(deletions(&cluster, name), [], "{name}");
    }
    delete_from(&cluster, &["s1", "s2", "s3"]);
    wait_for_deletion(&cluster).await;
    for name in ["s1", "s3"] {
        assert_eq!(deletions(&cluster, name), [(SHARD, 1)], "{name}");
    }
    controller.close().await;
}

/// The controller closes while a data server doesn't answer: the deletion ends there, for the next controller
/// to go on with.
#[compio::test]
async fn test_controller_close_ends_the_deletion() {
    let cluster = Cluster::new(deleting(steady_shard(1, &["s1"]))).await;
    cluster.get("s1").hang();
    let controller = cluster.controller();
    cluster.get("s1").delete_shard.expect(SHARD, 1).await;
    controller.close().await;
    assert_eq!(cluster.shard().await, deleting(steady_shard(1, &["s1"])));
    assert!(cluster.owner.deleted.borrow().is_empty());
}

/// The namespace is deleted in the middle of a split: the children go once the copies of the parent are gone, whose
/// leader would stream to them, and each in its own term. The status of the parent goes last. One is gone already.
#[compio::test]
async fn test_controller_delete_deletes_the_children_of_its_split() {
    let parent = deleting(ShardMetadata {
        split: SplitMetadata {
            child_shard_ids: vec![6, 7],
            ..Default::default()
        }
        .into(),
        ..steady_shard(5, &["s1"])
    });
    let child = deleting(ShardMetadata {
        split: SplitMetadata {
            parent_shard_id: SHARD,
            ..Default::default()
        }
        .into(),
        ..steady_shard(1, &["s2"])
    });
    let cluster = Cluster::with_shards([(SHARD, parent), (7, child)]).await;
    let s1 = cluster.get("s1");
    s1.delete_shard.answer(Err(unreachable()));
    delete_from(&cluster, &["s2"]);
    let controller = cluster.controller();
    s1.delete_shard.expect(SHARD, 5).await;
    s1.delete_shard.expect(SHARD, 5).await;
    assert_eq!(deletions(&cluster, "s2"), []);
    delete_from(&cluster, &["s1"]);
    wait_for_deletion(&cluster).await;
    assert_eq!(*cluster.owner.deleted.borrow(), [SHARD]);
    assert_eq!(deletions(&cluster, "s2"), [(7, 1)]);

    assert_eq!(cluster.find(7).await, None);
    controller.close().await;
}

/// A deletion ends the workers of the term first: a fence that comes later would create the shard again.
#[compio::test]
async fn test_controller_delete_ends_the_workers_of_the_term() {
    let mut cluster = Cluster::new(new_shard(&["s1", "s2", "s3"])).await;
    cluster.periods.retry = Duration::from_millis(1);
    cluster.fences("s1", 1, 0);
    cluster.fences("s2", 1, 0);
    for _ in 0..20 {
        cluster.misses_fence("s3");
    }
    cluster.leads("s1");
    cluster.leads("s2");
    let controller = cluster.controller();
    // The worker fences s3 in vain
    cluster.expect_fence(&["s3", "s3"], 2).await;
    cluster
        .metadata
        .delete_namespace_status(NAMESPACE)
        .await
        .unwrap();
    delete_from(&cluster, &["s1", "s2", "s3"]);
    controller.delete();
    wait_for_deletion(&cluster).await;
    // The worker would have tried again by then
    oxia_rt::sleep(Duration::from_millis(30)).await;
    let last = cluster.get("s3").calls().last().cloned().unwrap();
    assert!(last.starts_with("DeleteShard"), "{last}");
    controller.close().await;
}

/// A round of the periodic tasks stores nothing if it changed nothing: a store writes the status of the whole
/// cluster.
#[compio::test]
async fn test_controller_handle_periodic_tasks_persists_only_dirty_state() {
    let cluster = Cluster::new(steady_shard(1, &["s1"])).await;
    let controller = cluster.steady_controller().await;
    let before = cluster.metadata.status().await.unwrap();
    controller.delete_removed_copies().await;
    let after = cluster.metadata.status().await.unwrap();
    assert!(Rc::ptr_eq(&before, &after));

    cluster
        .change(|shard| shard.pending_delete_shard_nodes = servers(&["s2"]))
        .await;
    delete_from(&cluster, &["s2"]);
    controller.delete_removed_copies().await;
    assert_eq!(deletions(&cluster, "s2"), [(SHARD, 1)]);
    assert_eq!(cluster.shard().await, steady_shard(1, &["s1"]));
    controller.close().await;
}

/// A round whose read of the status fails leaves its work to the next one, and so does a store that fails.
#[compio::test]
async fn test_controller_handle_periodic_tasks_skips_shard_status_load_error() {
    let shard = ShardMetadata {
        pending_delete_shard_nodes: servers(&["s2"]),
        ..steady_shard(1, &["s1"])
    };
    let cluster = Cluster::new(shard.clone()).await;
    let controller = cluster.steady_controller().await;
    cluster.fail_loads(1).await;
    controller.delete_removed_copies().await;
    assert_eq!(cluster.faults.loads.get(), 0);
    assert!(deletions(&cluster, "s2").is_empty());

    delete_from(&cluster, &["s2"]);
    cluster.faults.stores.set(1);
    controller.delete_removed_copies().await;
    assert_eq!(deletions(&cluster, "s2"), [(SHARD, 1)]);
    controller.close().await;
    assert_eq!(cluster.shard().await, shard);
}

/// A data server that fails, such as a dead one that was replaced, stays pending, and the others are deleted.
#[compio::test]
async fn test_controller_handle_pending_delete_shard_deletes_past_a_failed_data_server() {
    let cluster = Cluster::new(ShardMetadata {
        pending_delete_shard_nodes: servers(&["s2", "s3"]),
        ..steady_shard(1, &["s1"])
    })
    .await;
    let controller = cluster.steady_controller().await;
    cluster.get("s2").delete_shard.answer(Err(unreachable()));
    delete_from(&cluster, &["s3"]);
    controller.delete_removed_copies().await;
    assert_eq!(deletions(&cluster, "s2"), [(SHARD, 1)]);
    assert_eq!(deletions(&cluster, "s3"), [(SHARD, 1)]);
    let shard = cluster.shard().await;
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s2"]);
    controller.close().await;
}

/// What changes while a data server deletes its copy stays: the deletion of the namespace, and the updates of a
/// split. Go's `TestControllerHandlePeriodicTasksKeepsSplitUpdates` too.
#[compio::test]
async fn test_controller_handle_periodic_tasks_keeps_namespace_deletion() {
    type Update = fn(&mut ShardMetadata);
    let updates: [Update; 2] = [
        |shard| shard.status = ShardStatus::Deleting.into(),
        |shard| shard.split.get_or_insert_default().split_point = 500,
    ];
    for update in updates {
        let cluster = Cluster::new(ShardMetadata {
            pending_delete_shard_nodes: servers(&["s2"]),
            ..steady_shard(1, &["s1"])
        })
        .await;
        let controller = cluster.steady_controller().await;
        let updated = async {
            cluster.get("s2").delete_shard.expect(SHARD, 1).await;
            cluster.change(update).await;
            delete_from(&cluster, &["s2"]);
        };
        futures_util::join!(controller.delete_removed_copies(), updated);
        let mut expected = steady_shard(1, &["s1"]);
        update(&mut expected);
        assert_eq!(cluster.shard().await, expected);
        controller.close().await;
    }
}

/// The shard is removed while a data server deletes its copy: the end of that doesn't bring it back.
#[compio::test]
async fn test_controller_handle_pending_delete_shard_keeps_removed_shard() {
    let cluster = Cluster::with_shards([
        (
            SHARD,
            ShardMetadata {
                pending_delete_shard_nodes: servers(&["s2"]),
                ..steady_shard(1, &["s1"])
            },
        ),
        (SHARD + 1, steady_shard(1, &["s1"])),
    ])
    .await;
    let controller = cluster.steady_controller().await;
    let removed = async {
        cluster.get("s2").delete_shard.expect(SHARD, 1).await;
        cluster
            .metadata
            .delete_shard_status(NAMESPACE, SHARD)
            .await
            .unwrap();
        delete_from(&cluster, &["s2"]);
    };
    futures_util::join!(controller.delete_removed_copies(), removed);
    assert_eq!(cluster.find(SHARD).await, None);
    controller.close().await;
}

/// A dead data server that doesn't answer the deletion of its copy holds up no election. The data server that has
/// deleted its copy meanwhile may have got another one in the later term: it stays pending.
#[compio::test]
async fn test_controller_handle_pending_delete_shard_leaves_the_turn_to_the_elections() {
    let cluster = Cluster::new(ShardMetadata {
        pending_delete_shard_nodes: servers(&["s2"]),
        ..steady_shard(1, &["s1"])
    })
    .await;
    let controller = cluster.steady_controller().await;
    let elected = async {
        cluster.get("s2").delete_shard.expect(SHARD, 1).await;
        cluster.fences("s1", 1, 0);
        cluster.leads("s1");
        controller.data_server_failed("s1");
        cluster.wait_for_leader("s1", 2).await;
        delete_from(&cluster, &["s2"]);
    };
    futures_util::join!(controller.delete_removed_copies(), elected);
    let shard = cluster.shard().await;
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s2"]);

    // One that is in a later term refuses
    cluster
        .get("s2")
        .delete_shard
        .answer(Err(ProtocolError::InvalidTerm.into()));
    controller.delete_removed_copies().await;
    assert_eq!(deletions(&cluster, "s2"), [(SHARD, 2)]);
    let shard = cluster.shard().await;
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s2"]);
    controller.close().await;
}
