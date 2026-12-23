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

use bytes::Bytes;
use http::HeaderMap;
use oxia_rt::Runtime;

use super::*;
use crate::connection::tests::{Fake, Health, UNARY, run, start, until};
use oxia_error::Code;

#[test]
fn test_client_pool_removes_connection_after_health_failure() {
    removes_connection(Health::NotServing, Duration::from_millis(10));
}

#[test]
fn test_client_pool_removes_connection_when_health_ping_hangs() {
    removes_connection(Health::Blocking, Duration::from_millis(10));
}

#[test]
fn test_client_pool_keeps_connection_on_transient_health_failures() {
    keeps_connection(
        Health::Failing(CONNECTION_HEALTH_FAILURE_THRESHOLD - 1),
        Duration::from_millis(300),
    );
}

#[test]
fn test_client_pool_removes_connection_after_consecutive_health_failures() {
    removes_connection(Health::Failing(1000), Duration::from_millis(10));
}

#[test]
fn test_client_pool_keeps_connection_when_health_is_serving() {
    keeps_connection(Health::Serving, Duration::from_millis(250));
}

#[test]
fn test_client_pool_keeps_connection_when_health_check_is_unsupported() {
    keeps_connection(Health::Unimplemented, Duration::from_millis(100));
}

#[test]
fn test_client_pool_get_rpc_returns_connection_error() {
    Runtime::block_on_compio(|runtime| async move {
        let pool = ClientPool::new(&runtime, None, None);
        let status = pool.health_rpc("localhost").unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument);
        assert!(pool.connections.borrow().is_empty());
    })
    .expect("compio starts");
}

#[test]
fn test_client_pool_get_rpc_reuses_connection() {
    Runtime::block_on_compio(|runtime| async move {
        let pool = ClientPool::new(&runtime, None, None);
        let health = pool.health_rpc("localhost:1").unwrap();
        let replication = pool.replication_rpc("localhost:1").unwrap();
        assert!(Rc::ptr_eq(&health, &replication));
        assert_eq!(pool.connections.borrow().len(), 1);
        assert_eq!(format!("{pool:?}"), "ClientPool { connections: 1, .. }");
        pool.close();
    })
    .expect("compio starts");
}

#[test]
fn test_client_pool_close_closes_the_connections() {
    run(|runtime| async move {
        let fake = Fake::new();
        let server = start(&runtime, &fake).await;
        let pool = ClientPool::new(&runtime, None, None);
        let target = format!("127.0.0.1:{}", server.port());
        let connection = pool.replication_rpc(&target).unwrap();
        pool.close();
        let invoked = connection.invoke(UNARY, Bytes::new(), HeaderMap::new(), None);
        assert_eq!(invoked.await.unwrap_err().code(), Code::Cancelled);
        assert!(pool.connections.borrow().is_empty());
        server.close().await;
    });
}

#[test]
fn test_client_pool_remove_connection_ignores_connection_close_error() {
    Runtime::block_on_compio(|runtime| async move {
        let pool = ClientPool::new(&runtime, None, None);
        let connection = pool.replication_rpc("localhost:1").unwrap();
        connection.close();
        remove_connection(&Rc::downgrade(&pool.connections), "localhost:1");
        assert!(pool.connections.borrow().is_empty());
        let next = pool.replication_rpc("localhost:1").unwrap();
        assert!(!Rc::ptr_eq(&connection, &next));
        assert_eq!(pool.connections.borrow().len(), 1);
    })
    .expect("compio starts");
}

#[test]
fn test_client_pool_remove_connection_keeps_other_targets() {
    Runtime::block_on_compio(|runtime| async move {
        let pool = ClientPool::new(&runtime, None, None);
        let connection = pool.replication_rpc("localhost:1").unwrap();
        remove_connection(&Rc::downgrade(&pool.connections), "localhost:2");
        let kept = pool.replication_rpc("localhost:1").unwrap();
        assert!(Rc::ptr_eq(&connection, &kept));
        let connections = Rc::downgrade(&pool.connections);
        drop(pool);
        remove_connection(&connections, "localhost:1");
    })
    .expect("compio starts");
}

/// A pool closes its connections in the order of their targets, which two runs
/// share: closing a connection fails its calls, so in the order of a hash map,
/// whose keys differ between two runs of a process, the calls would fail in
/// another order, and a seed of the simulation wouldn't replay.
#[test]
fn test_client_pool_close_closes_the_connections_in_target_order() {
    let first = Runtime::block_on_compio(failures_on_close).expect("compio starts");
    assert_eq!(first.len(), 8);
    assert_eq!(
        Runtime::block_on_compio(failures_on_close).expect("compio starts"),
        first
    );
}

/// A pool with a connection to each of 8 servers that never answer, and a call
/// in flight on each: the ranks of their targets, in the order of the targets,
/// in the order in which the calls fail as the pool closes. Ranks, and not the
/// targets, as the ports differ between two runs on real compio.
async fn failures_on_close(runtime: Runtime) -> Vec<usize> {
    let pool = ClientPool::new(&runtime, None, None);
    let failed = Rc::new(RefCell::new(Vec::new()));
    let (mut targets, mut servers, mut calls) = (Vec::new(), Vec::new(), Vec::new());
    for _ in 0..8 {
        let listener = compio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
        servers.push(runtime.spawn(async move {
            let accepted = listener.accept().await;
            std::future::pending::<()>().await;
            drop(accepted);
        }));
        let connection = pool.replication_rpc(&target).unwrap();
        let failed = Rc::clone(&failed);
        targets.push(target.clone());
        calls.push(runtime.spawn(async move {
            let invoked = connection.invoke(UNARY, Bytes::new(), HeaderMap::new(), None);
            assert_eq!(invoked.await.unwrap_err().code(), Code::Cancelled);
            failed.borrow_mut().push(target);
        }));
    }
    runtime.sleep(Duration::from_millis(100)).await;

    pool.close();

    for call in calls {
        call.await;
    }
    drop(servers);
    targets.sort();
    let rank = |target: &String| targets.binary_search(target).unwrap();
    failed.take().iter().map(rank).collect()
}

/// The checks that fail in a row after which the connection is broken.
const CONNECTION_HEALTH_FAILURE_THRESHOLD: u32 = 3;

/// Checks that a pool removes the connection to a server whose checks of
/// health answer as `health`, each with `ping_timeout`.
fn removes_connection(health: Health, ping_timeout: Duration) {
    run(|runtime| async move {
        let (server, pool, target) = pool_with_connection(&runtime, health, ping_timeout).await;
        until(&runtime, || {
            !pool.connections.borrow().contains_key(&target)
        })
        .await;
        drop(server);
    });
}

/// Checks that a pool keeps the connection to a server whose checks of
/// health answer as `health`, for `period`.
fn keeps_connection(health: Health, period: Duration) {
    run(|runtime| async move {
        let ping_timeout = Duration::from_secs(1);
        let (server, pool, target) = pool_with_connection(&runtime, health, ping_timeout).await;
        let connection = Rc::clone(&pool.connections.borrow()[&target]);
        runtime.sleep(period).await;
        let kept = &pool.connections.borrow()[&target];
        assert!(Rc::ptr_eq(&connection, kept));
        drop(server);
    });
}

/// A server whose checks of health answer as `health`, and a pool with a
/// connection to it that checks every 10 ms, each with `ping_timeout`.
async fn pool_with_connection(
    runtime: &Runtime,
    health: Health,
    ping_timeout: Duration,
) -> (crate::grpc_server::GrpcServer, ClientPool, String) {
    let fake = Fake::new();
    fake.health.set(health);
    let server = start(runtime, &fake).await;
    let target = format!("127.0.0.1:{}", server.port());
    let pool = ClientPool::new(runtime, None, None);
    let connection = Connection::with_health_config(
        runtime,
        &target,
        None,
        None,
        pool.remove_connection_callback(),
        Duration::from_millis(10),
        ping_timeout,
    )
    .unwrap();
    pool.connections
        .borrow_mut()
        .insert(target.clone(), connection);
    (server, pool, target)
}
