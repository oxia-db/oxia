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

use std::cell::Cell;
use std::future::pending;
use std::net::SocketAddr;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use compio_sim::fs::OpFilter;
use compio_sim::process;
use http::HeaderMap;
use oxia_ds_server::error::SlotError;
use oxia_error::{Code, Status};
use oxia_proto::grpc::health::v1::HealthCheckResponse;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_rpc::client::ClientPool;
use oxia_rpc::error::GrpcServerError;
use oxia_rt::sleep;
use tokio::sync::oneshot;
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

use super::*;
use crate::{Client, Coordinator};

const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

#[test]
fn test_cluster_starts_its_servers_on_the_network() {
    crate::test("test_cluster_starts_its_servers_on_the_network", || async {
        let cluster = Cluster::new(3, NonZeroUsize::new(2).unwrap());
        assert_eq!(cluster.len(), 3);
        assert!(!cluster.is_empty());
        for i in 0..cluster.len() {
            cluster.start(i).await.unwrap();
        }
        for i in 0..cluster.len() {
            health(&cluster.internal_address(i)).await.unwrap();
            health(&cluster.public_address(i)).await.unwrap();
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

/// The configuration of a test sets the size of the segments of the logs. Those of 1 MiB have room for
/// one of these writes each, so the log starts a segment for each, where one of 64 MiB takes them all.
#[test]
fn test_cluster_writes_segments_of_the_size_that_a_test_sets() {
    crate::test(
        "test_cluster_writes_segments_of_the_size_that_a_test_sets",
        || async {
            let small: fn(&mut Config) =
                |config| config.storage.wal.segment_size = Some(1024 * 1024);
            for (configure, several) in [(small, true), (|_| {}, false)] {
                let cluster = Cluster::with_config(1, NonZeroUsize::MIN, configure);
                cluster.start(0).await.unwrap();
                let leader = Coordinator::new(&cluster).elect_and_add_followers().await;
                let client = Client::new(&cluster);
                for n in 0..5 {
                    let key = format!("k{n}");
                    client
                        .write(leader, &key, &[b'v'; 600 * 1024])
                        .await
                        .unwrap();
                }
                // Each is named after the offset of its first entry
                let last = last_segment(&cluster);
                assert_eq!(last >= 4, several, "{last}");
            }
        },
    );
}

/// The offset that the last segment of the logs on the disk of server 0 starts at.
fn last_segment(cluster: &Cluster) -> u64 {
    let image = cluster.disk(0).image();
    let paths = image.list();
    let logs = paths.iter().filter(|path| path.starts_with(WAL_DIR));
    let segments = logs.filter(|path| path.extension().is_some_and(|ext| ext == "txnx"));
    let offsets = segments.map(|path| path.file_stem().unwrap().to_str().unwrap().parse().unwrap());
    offsets.max().expect("the log has a segment")
}

#[test]
fn test_cluster_crash_ends_the_server_and_keeps_what_its_disk_synced() {
    crate::test(
        "test_cluster_crash_ends_the_server_and_keeps_what_its_disk_synced",
        || async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            cluster.crash(0);
            assert!(!cluster.is_running(0));
            let status = health(&cluster.internal_address(0)).await;
            assert_eq!(status.unwrap_err().code(), Code::Unavailable);
            let manifest = PathBuf::from("/oxia/db/MANIFEST");
            assert!(cluster.disk(0).snapshot().read(&manifest).is_some());

            cluster.start(0).await.unwrap();
            health(&cluster.internal_address(0)).await.unwrap();
            cluster.close(0).await;
            assert!(!cluster.is_running(0));
            cluster.close(0).await;
            cluster.crash(0);
        },
    );
}

#[test]
fn test_cluster_start_fails_as_the_server() {
    crate::test("test_cluster_start_fails_as_the_server", || async {
        let cluster = Cluster::new(2, NonZeroUsize::MIN);
        cluster.disk(0).fail_at(1, libc::EIO, OpFilter::any());
        let error = cluster.start(0).await.unwrap_err();
        assert!(
            matches!(
                error,
                DataServerError::SlotFailed(SlotError::ManifestReadFailed { .. })
            ),
            "{error}"
        );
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
        assert!(
            matches!(
                error,
                DataServerError::PortFailed(GrpcServerError::BindFailed { .. })
            ),
            "{error}"
        );
    });
}

#[test]
#[should_panic(expected = "server-0 runs already")]
fn test_cluster_start_refuses_a_server_that_runs() {
    crate::test("test_cluster_start_refuses_a_server_that_runs", || async {
        let cluster = Cluster::new(1, NonZeroUsize::MIN);
        cluster.start(0).await.unwrap();
        let _ = cluster.start(0).await;
    });
}

async fn health(address: &str) -> Result<(), Status> {
    let pool = ClientPool::new(None, None);
    let client = pool.client(address)?;
    let timeout = Some(Duration::from_secs(30));
    let response = client
        .invoke(HEALTH_CHECK, Bytes::new(), HeaderMap::new(), timeout)
        .await?;
    pool.close();
    let response = HealthCheckResponse::decode_from_slice(&response).unwrap();
    assert_eq!(response.status, ServingStatus::SERVING);
    Ok(())
}

/// A server that panics fails the seed: here its ctl slot does, as it logs a line of a call.
#[test]
#[should_panic(expected = "a server doesn't panic")]
fn test_cluster_fails_with_a_server_that_panics() {
    crate::test("test_cluster_fails_with_a_server_that_panics", || async {
        let _logs = tracing::subscriber::set_default(tracing_subscriber::registry().with(ABug));
        let cluster = Cluster::new(1, NonZeroUsize::MIN);
        cluster.start(0).await.unwrap();
        let pool = ClientPool::new(None, None);
        let client = pool.client(&cluster.internal_address(0)).unwrap();
        let handshake = "/replication.OxiaCoordination/Handshake";
        let message = Bytes::from_static(b"\x0a\x09cluster-a");
        let _ = client
            .invoke(handshake, message, HeaderMap::new(), None)
            .await;
        // The seed fails meanwhile
        sleep(Duration::from_secs(60)).await;
    });
}

/// Panics as a server logs that it received a handshake.
struct ABug;

impl<S: tracing::Subscriber> Layer<S> for ABug {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if event
            .metadata()
            .target()
            .ends_with("ctl::handler::coordination")
        {
            panic!("a bug");
        }
    }
}
