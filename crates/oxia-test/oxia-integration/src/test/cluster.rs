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

use std::future::pending;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use compio_sim::fs::OpFilter;
use http::HeaderMap;
use oxia_error::{Code, Status};
use oxia_proto::grpc::health::v1::HealthCheckResponse;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_rpc::client_pool::ClientPool;
use oxia_rpc::sim_faults::MethodClass;

use super::*;

#[test]
fn test_cluster_starts_its_servers_on_the_network() {
    crate::test(|_| async {
        let cluster = Cluster::new(3, NonZeroUsize::new(2).unwrap());
        assert_eq!(cluster.len(), 3);
        assert!(!cluster.is_empty());
        for i in 0..cluster.len() {
            cluster.start(i).await.unwrap();
        }
        for i in 0..cluster.len() {
            assert_eq!(health(&cluster, &cluster.internal_address(i)).await, Ok(()));
            assert_eq!(health(&cluster, &cluster.public_address(i)).await, Ok(()));
        }
        let ip = cluster.machine(2).ip();
        assert_eq!(cluster.internal_address(2), format!("{ip}:6649"));
        assert_eq!(cluster.public_address(2), format!("{ip}:6648"));
        assert_eq!(
            format!("{cluster:?}"),
            "Cluster { running: [true, true, true], .. }"
        );
    });
}

#[test]
fn test_cluster_crash_ends_the_server_and_keeps_what_its_disk_synced() {
    crate::test(|_| async {
        let cluster = Cluster::new(1, NonZeroUsize::MIN);
        cluster.start(0).await.unwrap();
        cluster.crash(0);
        assert!(!cluster.is_running(0));
        let status = health(&cluster, &cluster.internal_address(0)).await;
        assert_eq!(status.unwrap_err().code(), Code::Unavailable);
        let manifest = PathBuf::from("/oxia/db/MANIFEST");
        assert!(cluster.disk(0).snapshot().read(&manifest).is_some());

        cluster.start(0).await.unwrap();
        assert_eq!(health(&cluster, &cluster.internal_address(0)).await, Ok(()));
        cluster.close(0).await;
        assert!(!cluster.is_running(0));
        cluster.close(0).await;
        cluster.crash(0);
    });
}

#[test]
fn test_cluster_start_fails_as_the_server() {
    crate::test(|_| async {
        let cluster = Cluster::new(2, NonZeroUsize::MIN);
        cluster.disk(0).fail_at(1, libc::EIO, OpFilter::any());
        let error = cluster.start(0).await.unwrap_err();
        assert!(matches!(error, StartError::Snapshots(_)), "{error}");
        assert!(!cluster.is_running(0));

        // The port taken on the server's machine, by another process
        let taken: SocketAddr = cluster.internal_address(1).parse().unwrap();
        let (bound, binding) = oneshot::channel();
        let bound = Cell::new(Some(bound));
        process::spawn_on(cluster.machine(1), "squatter", move || {
            let bound = bound.take();
            async move {
                let listener = std::net::TcpListener::bind(taken);
                if let Some(bound) = bound {
                    let _ = bound.send(());
                }
                let _listener = listener.unwrap();
                pending::<()>().await;
            }
        });
        binding.await.unwrap();
        let error = cluster.start(1).await.unwrap_err();
        assert!(matches!(error, StartError::Bind(_)), "{error}");
    });
}

#[test]
#[should_panic(expected = "server 0 runs already")]
fn test_cluster_start_refuses_a_server_that_runs() {
    crate::test(|_| async {
        let cluster = Cluster::new(1, NonZeroUsize::MIN);
        cluster.start(0).await.unwrap();
        let _ = cluster.start(0).await;
    });
}

async fn health(cluster: &Cluster, address: &str) -> Result<(), Status> {
    let pool = ClientPool::new(cluster.runtime(), None, None);
    let connection = pool.health_rpc(address)?;
    let timeout = Some(Duration::from_secs(30));
    let response = connection
        .invoke(HEALTH_CHECK, Bytes::new(), HeaderMap::new(), timeout)
        .await?;
    pool.close();
    let response = HealthCheckResponse::decode_from_slice(&response).unwrap();
    assert_eq!(response.status, ServingStatus::SERVING);
    Ok(())
}

const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

#[test]
fn test_cluster_set_grpc_faults_lasts_as_long_as_the_cluster() {
    crate::test(|_| async {
        let faults = GrpcFaults::none().with_rate(MethodClass::Write, 10);
        {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.set_grpc_faults(faults);
            let forced = compio_sim::buggify::value::<GrpcFaults>(GrpcFaults::SWITCH);
            assert_eq!(forced, Some(faults));
        }
        let forced = compio_sim::buggify::value::<GrpcFaults>(GrpcFaults::SWITCH);
        assert_eq!(forced, Some(GrpcFaults::none()));
    });
}
