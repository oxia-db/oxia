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

//! Tests of the harness itself: a server's disk that stalls where the test
//! asks ([`Cluster::stall`]), and the servers' logs ([`Cluster::logs`]).

#![cfg(compio_sim)]

use std::cell::Cell;
use std::num::NonZeroUsize;
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use oxia_config::DEFAULT_NAMESPACE;
use oxia_integration::{Client, Cluster, Coordinator, Match, Operation, SHARD, test};
use oxia_proto::io::oxia::proto::v1::Status as KvStatus;

/// A server that starts waits on the disk operation that a stall holds, and
/// starts once it is released.
#[test]
fn test_cluster_stall_holds_a_server_starting() {
    test(|runtime| async move {
        let cluster = Rc::new(Cluster::new(1, NonZeroUsize::MIN));
        let stall = cluster.stall(0, Match::new(Operation::Sync, "/oxia/db/"));
        let starting = runtime.spawn({
            let cluster = Rc::clone(&cluster);
            async move { cluster.start(0).await }
        });
        assert!(stall.stalled().await.starts_with(Path::new("/oxia/db/")));
        runtime.sleep(Duration::from_secs(60)).await;
        assert!(!cluster.is_running(0));
        stall.release();
        starting.await.expect("the server starts");
        assert!(cluster.is_running(0));
    });
}

/// A put waits while every server's log stalls on its write, and is
/// acknowledged once the stalls are released.
#[test]
fn test_cluster_stall_holds_a_write_on_the_log() {
    test(|runtime| async move {
        let cluster = Rc::new(started_cluster().await);
        let coordinator = Coordinator::new(&cluster);
        let leader = coordinator.elect_and_add_followers().await;
        let stalls: Vec<_> = (0..cluster.len())
            .map(|i| cluster.stall(i, Match::new(Operation::Write, "/oxia/wal/")))
            .collect();
        let acknowledged = Rc::new(Cell::new(false));
        let put = runtime.spawn({
            let (cluster, acknowledged) = (Rc::clone(&cluster), Rc::clone(&acknowledged));
            async move {
                let status = Client::new(&cluster).put(leader, "k", b"v").await;
                acknowledged.set(true);
                status
            }
        });
        assert!(
            stalls[leader]
                .stalled()
                .await
                .starts_with(Path::new("/oxia/wal/"))
        );
        runtime.sleep(Duration::from_secs(1)).await;
        assert!(!acknowledged.get());
        drop(stalls);
        assert_eq!(put.await.expect("the put is acknowledged"), KvStatus::OK);
    });
}

/// The logs of the servers come with their fields, and the index of the
/// server that logged them.
#[test]
fn test_cluster_logs_are_the_servers_events() {
    test(|_| async {
        let cluster = started_cluster().await;
        let coordinator = Coordinator::new(&cluster);
        coordinator.elect_and_add_followers().await;
        let logs = cluster.logs();
        for i in 0..cluster.len() {
            let new_term = logs
                .iter()
                .find(|event| event.server == i && event.message == "Received NewTerm request")
                .unwrap_or_else(|| panic!("server {i} logs its NewTerm: {logs:#?}"));
            assert_eq!(new_term.namespace(), Some(DEFAULT_NAMESPACE));
            assert_eq!(new_term.shard(), Some(SHARD));
            assert_eq!(new_term.field("term"), Some("1"));
            assert!(new_term.target.starts_with("oxia_dataserver"));
        }
    });
}

/// A cluster of 3 servers of 1 core each, all started.
async fn started_cluster() -> Cluster {
    let cluster = Cluster::new(3, NonZeroUsize::MIN);
    for i in 0..cluster.len() {
        cluster.start(i).await.expect("a server starts");
    }
    cluster
}
