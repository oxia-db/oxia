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

use super::fixtures::*;
use super::*;

/// The server serves its metrics on the port of its options, as Go's `New`,
/// and not when they are disabled.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_new_serves_its_metrics() {
    let _ports = ports();
    let dir = DataDir::new("metrics");
    let server = Server::try_new(options(1, &dir)).unwrap();
    let port = server.metrics.as_ref().unwrap().port();

    let response = get_metrics(port);

    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    let body = response.split_once("\r\n\r\n").unwrap().1;
    assert_eq!(&body[..7], "# HELP ");
    server.close().unwrap();
    let refused = std::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap_err();
    assert_eq!(refused.kind(), io::ErrorKind::ConnectionRefused);

    let mut disabled = options(1, &dir);
    disabled.observability.metric.enabled = Some(false);
    let server = Server::try_new(disabled).unwrap();
    assert!(server.metrics.is_none());
    server.close().unwrap();
}

/// A server that leads a shard, with a follower behind the first entry of its
/// log, and takes a write and a session through its public port, serves Go's
/// metrics of it all on `/metrics`: those of the gRPC calls, of the log, of
/// the database and of its store, roble's, of the leader, of its follower and
/// of the snapshot it sends it, of the checksums, of the sessions, of the
/// controllers and of the clients of the assignments, and the target's.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_serves_the_go_metrics() {
    // The leader's database holds the entries up to 9, and its log the
    // entries 10 and 11 alone: the follower gets a snapshot
    const APPLIED: i64 = 9;
    const HEAD: i64 = 11;
    // The metrics are the process's, which the other tests record too, some
    // of them leading the shard 0 of the default namespace: this test's shard
    // is in a namespace of its own, so that the series of its labels are its
    const NAMESPACE: &str = "go-metrics";
    const SHARD: [&str; 2] = ["oxia_namespace=\"go-metrics\"", "shard=\"0\""];
    let _ports = ports();
    let leader_dir = DataDir::new("go-metrics-leader");
    let follower_dir = DataDir::new("go-metrics-follower");
    seed_shard(&leader_dir, NAMESPACE, APPLIED + 1..=HEAD, APPLIED);
    bind_instance(&follower_dir);
    let mut options = options(1, &leader_dir);
    // The client of the test calls the authority `a:1`
    options.feature_flags.authority_validation = Some(false);
    let server = Server::try_new(options).unwrap();
    let follower = Server::try_new(self::options(1, &follower_dir)).unwrap();
    let follower_address = format!("127.0.0.1:{}", follower.internal_port());
    let (internal, public) = (server.internal_port(), server.public_port());
    let follower_port = follower.internal_port();
    let metrics_port = server.metrics.as_ref().unwrap().port();
    let follower_label = format!("follower=\"127.0.0.1:{follower_port}\"");
    let acked_by = follower_label.clone();
    let text = Runtime::block_on_compio(|runtime| async move {
        let coordinator = connect(&runtime, internal).await;
        let follower = connect(&runtime, follower_port).await;
        let new_term = NewTermRequest {
            namespace: NAMESPACE.into(),
            ..new_term_request(1)
        };
        let head: NewTermResponse = coordinate(&follower, NEW_TERM, &new_term).await;
        let _: NewTermResponse = coordinate(&coordinator, NEW_TERM, &new_term).await;
        let become_leader = BecomeLeaderRequest {
            namespace: NAMESPACE.into(),
            shard: 0,
            term: 1,
            replication_factor: 2,
            follower_maps: [(follower_address, head.head_entry_id.into_option().unwrap())]
                .into_iter()
                .collect(),
            // Enabled by the first entry of the term, a control request
            features_supported: vec![Feature::FEATURE_DB_CHECKSUM.into()],
            ..BecomeLeaderRequest::default()
        };
        let _: BecomeLeaderResponse = coordinate(&coordinator, BECOME_LEADER, &become_leader).await;
        let leader = ShardAssignment {
            shard: 0,
            leader: format!("127.0.0.1:{public}").into_bytes(),
            ..ShardAssignment::default()
        };
        let namespace = NamespaceShardsAssignment {
            assignments: vec![leader],
            ..NamespaceShardsAssignment::default()
        };
        let assignments = ShardAssignments {
            namespaces: [(NAMESPACE.to_owned(), namespace)].into_iter().collect(),
            ..ShardAssignments::default()
        };
        let assignments = assignments.encode_to_vec();
        let messages: [&[u8]; 1] = [&assignments];
        let (pushed, _send) =
            start(&coordinator, PUSH_SHARD_ASSIGNMENTS, &INSTANCE, &messages).await;
        let (_, (code, message, _)) = answer(pushed).await;
        assert_eq!(code, "0", "{message}");
        let client = connect(&runtime, public).await;
        let write = PbWriteRequest {
            puts: vec![put("key", "value")],
            ..PbWriteRequest::default()
        };
        let headers = [("shard-id", "0"), ("namespace", NAMESPACE)];
        let (call, _send) = start(&client, WRITE_STREAM, &headers, &[&write.encode_to_vec()]).await;
        let (messages, (code, message, _)) = answer(call).await;
        assert_eq!(code, "0", "{message}");
        assert_eq!(messages.len(), 1);
        let session = CreateSessionRequest {
            shard: 0,
            session_timeout_ms: 5_000,
            client_identity: "go-metrics".into(),
            ..CreateSessionRequest::default()
        };
        let (call, _send) = start(
            &client,
            CREATE_SESSION,
            &headers[1..],
            &[&session.encode_to_vec()],
        )
        .await;
        let (_, (code, message, _)) = answer(call).await;
        assert_eq!(code, "0", "{message}");
        // A client of the assignments, which stays while the metrics are read
        let request = ShardAssignmentsRequest {
            namespace: NAMESPACE.into(),
            ..ShardAssignmentsRequest::default()
        };
        let (call, _assignments) = start(
            &client,
            GET_SHARD_ASSIGNMENTS,
            &[],
            &[&request.encode_to_vec()],
        )
        .await;
        let mut assignments = Messages::of(call).await;
        assignments.next().await.unwrap();

        // The follower acknowledges the entries once it installed the snapshot,
        // and both apply the request that enabled the checksums
        for _ in 0..1000 {
            let response = get_metrics(metrics_port);
            let text = response.split_once("\r\n\r\n").unwrap().1.to_owned();
            let acked = value(
                &text,
                "oxia_server_follower_ack_offset_count",
                &[acked_by.as_str()],
            );
            let checksum = value(&text, "oxia_dataserver_wal_checksum_count", &SHARD);
            if acked.is_some_and(|acked| acked > HEAD as f64) && checksum.is_some() {
                return text;
            }
            runtime.sleep(Duration::from_millis(10)).await;
        }
        panic!("the follower never acknowledged the entries, or no checksum came");
    })
    .unwrap();

    for (name, kind) in [
        ("grpc_server_started_total", "counter"),
        ("grpc_server_handled_total", "counter"),
        ("grpc_server_msg_received_total", "counter"),
        ("grpc_server_msg_sent_total", "counter"),
        ("oxia_server_wal_append_bytes_total", "counter"),
        ("oxia_server_wal_append_latency_seconds", "histogram"),
        ("oxia_server_wal_sync_latency_seconds", "histogram"),
        ("oxia_server_wal_read_bytes_total", "counter"),
        ("oxia_server_wal_trim_count_total", "counter"),
        ("oxia_server_wal_write_errors_count_total", "counter"),
        ("oxia_server_wal_entries_count", "gauge"),
        ("oxia_server_db_puts_count_total", "counter"),
        ("oxia_server_db_lists_count_total", "counter"),
        ("oxia_server_db_batch_write_latency_seconds", "histogram"),
        ("oxia_server_kv_write_ops_count_total", "counter"),
        ("oxia_server_kv_batch_commit_latency_seconds", "histogram"),
        ("oxia_server_kv_batch_size_bytes", "histogram"),
        ("oxia_server_kv_batch_count", "histogram"),
        ("oxia_server_leader_write_latency_seconds", "histogram"),
        ("oxia_server_leader_head_offset", "gauge"),
        ("oxia_server_leader_commit_offset", "gauge"),
        ("oxia_server_follower_ack_offset_count", "gauge"),
        ("oxia_server_follower_write_latency_seconds", "histogram"),
        ("oxia_dataserver_db_checksum_count", "gauge"),
        ("oxia_dataserver_wal_checksum_count", "gauge"),
        ("oxia_server_snapshots_started_count_total", "counter"),
        ("oxia_server_snapshots_completed_count_total", "counter"),
        ("oxia_server_snapshots_failed_count_total", "counter"),
        ("oxia_server_snapshots_sent_bytes_total", "counter"),
        ("oxia_server_snapshots_transfer_time_seconds", "histogram"),
        ("oxia_server_sessions_created_count_total", "counter"),
        ("oxia_server_sessions_closed_count_total", "counter"),
        ("oxia_server_sessions_expired_count_total", "counter"),
        ("oxia_server_session_active_count", "gauge"),
        ("oxia_server_leaders_count", "gauge"),
        ("oxia_server_followers_count", "gauge"),
        (
            "oxia_server_shards_assignments_active_clients_count",
            "gauge",
        ),
        ("target_info", "gauge"),
    ] {
        assert!(
            text.contains(&format!("\n# TYPE {name} {kind}\n")),
            "{name}\n{text}"
        );
    }
    let write_stream = [
        "grpc_code=\"OK\"",
        "grpc_method=\"WriteStream\"",
        "grpc_service=\"io.oxia.proto.v1.OxiaClient\"",
        "grpc_type=\"bidi_stream\"",
    ];
    for (name, labels, at_least) in [
        ("grpc_server_handled_total", &write_stream[..], 1.0),
        ("oxia_server_db_puts_count_total", &SHARD[..], 1.0),
        ("oxia_server_leader_head_offset", &SHARD[..], HEAD as f64),
        ("oxia_server_leader_commit_offset", &SHARD[..], HEAD as f64),
        (
            "oxia_server_follower_ack_offset_count",
            &[follower_label.as_str(), "shard=\"0\""][..],
            HEAD as f64,
        ),
        (
            "oxia_server_snapshots_completed_count_total",
            &["namespace=\"go-metrics\"", follower_label.as_str()][..],
            1.0,
        ),
        ("oxia_server_sessions_created_count_total", &SHARD[..], 1.0),
        ("oxia_server_session_active_count", &SHARD[..], 1.0),
        ("oxia_server_leaders_count", &[][..], 1.0),
        ("oxia_server_followers_count", &[][..], 1.0),
        (
            "oxia_server_shards_assignments_active_clients_count",
            &[][..],
            1.0,
        ),
    ] {
        let found = value(&text, name, labels);
        assert!(
            found.is_some_and(|found| found >= at_least),
            "{name}: {found:?}"
        );
    }
    let roble = text.lines().any(|line| {
        line.starts_with("# TYPE ") && !line.contains(" oxia_") && !line.contains(" grpc_")
    });
    assert!(roble, "no metric of roble's:\n{text}");
    server.close().unwrap();
    follower.close().unwrap();
}
