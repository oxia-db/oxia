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

use std::collections::BTreeMap;
use std::time::Duration;

use buffa::Message;
use oxia_ds_db::tests::put;
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    CreateSessionRequest, CreateSessionResponse, NamespaceShardsAssignment, ShardAssignment,
    ShardAssignments, ShardAssignmentsRequest, WriteRequest,
};
use oxia_proto::replication::{
    BecomeLeaderRequest, BecomeLeaderResponse, DeleteShardRequest, DeleteShardResponse, Feature,
    NewTermRequest, NewTermResponse, TruncateRequest, TruncateResponse,
};

use super::fixtures::{
    BECOME_LEADER, DELETE_SHARD, DataDir, GET_SHARD_ASSIGNMENTS, INSTANCE, NEW_TERM,
    PUSH_SHARD_ASSIGNMENTS, TRUNCATE, bind_instance, boot, call, config, connect, coordinate,
    get_metrics, new_server, new_term_request, ports, run_alone, seed_shard, standalone, start,
    value,
};
use super::standalone::ONE_SHARD;

const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
const CREATE_SESSION: &str = "/io.oxia.proto.v1.OxiaClient/CreateSession";

/// The series of the calls of each service are there before any call, with every code, at zero: those of
/// the health too, which the ctl slot serves, with and without an internal port. The metrics are the
/// process's, which each server has to itself.
#[compio::test]
async fn test_server_makes_the_series_of_its_services() {
    let dir = DataDir::for_child("series-member");
    let test = "test_server_makes_the_series_of_its_services";
    if run_alone(module_path!(), test, &dir) {
        return;
    }
    let server = boot(new_server(config(2, &dir))).await.unwrap();
    let text = get_metrics(server.metrics_port()).await;
    check_series(
        &text,
        &[
            ("grpc.health.v1.Health", 3),
            ("io.oxia.proto.v1.OxiaClient", 11),
            ("io.streamnative.oxia.proto.OxiaClient", 11),
            ("replication.OxiaCoordination", 10),
            ("replication.OxiaLogReplication", 3),
        ],
    );
    server.close().await.unwrap();
}

/// The same, of a server that has initial shards.
#[compio::test]
async fn test_standalone_makes_the_series_of_its_services() {
    let dir = DataDir::for_child("series-standalone");
    let test = "test_standalone_makes_the_series_of_its_services";
    if run_alone(module_path!(), test, &dir) {
        return;
    }
    let server = boot(standalone(config(2, &dir), ONE_SHARD)).await.unwrap();
    let text = get_metrics(server.metrics_port()).await;
    check_series(
        &text,
        &[
            ("grpc.health.v1.Health", 3),
            ("io.oxia.proto.v1.OxiaClient", 11),
            ("io.streamnative.oxia.proto.OxiaClient", 11),
        ],
    );
    server.close().await.unwrap();
}

/// Checks that `text` has the series of the servers' calls for `services`, each with its number of
/// methods, and for no other, all of them at zero but those of the checks of the health, which the start
/// of the test's server makes.
fn check_series(text: &str, services: &[(&str, usize)]) {
    let mut series = BTreeMap::<&str, usize>::new();
    for line in text.lines().filter(|line| line.starts_with("grpc_server_")) {
        let (_, service) = line.split_once("grpc_service=\"").unwrap();
        let (service, _) = service.split_once('"').unwrap();
        *series.entry(service).or_default() += 1;
        if !line.contains("grpc_method=\"Check\"") {
            assert!(line.ends_with(" 0"), "{line}");
        }
    }
    // For each method, three counters, and that of the calls handled for each of the 17 codes
    let expected = services
        .iter()
        .map(|&(name, methods)| (name, methods * (3 + 17)));
    assert_eq!(series, expected.collect());
}

/// The shards of the server add up in the counts of those that lead and of those that don't, over their
/// deletion too, and as one is made again.
#[compio::test]
async fn test_server_counts_its_shards_by_their_role() {
    let dir = DataDir::for_child("shard-counts");
    let test = "test_server_counts_its_shards_by_their_role";
    if run_alone(module_path!(), test, &dir) {
        return;
    }
    bind_instance(&dir).await;
    let server = boot(new_server(config(2, &dir))).await.unwrap();
    let metrics_port = server.metrics_port();
    let counts = async || {
        let text = get_metrics(metrics_port).await;
        ["leaders", "followers"]
            .map(|role| value(&text, &format!("oxia_server_{role}_count"), &[]).unwrap_or(0.0))
    };
    let coordinator = connect(server.internal_port());
    let new_term = async |shard, term| {
        let request = NewTermRequest {
            shard,
            ..new_term_request(term)
        };
        let _: NewTermResponse = coordinate(&coordinator, NEW_TERM, &request).await;
    };
    let lead = async |shard, term| {
        let request = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard,
            term,
            replication_factor: 1,
            ..BecomeLeaderRequest::default()
        };
        let _: BecomeLeaderResponse = coordinate(&coordinator, BECOME_LEADER, &request).await;
    };
    let delete = async |shard, term| {
        let request = DeleteShardRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard,
            term,
            ..DeleteShardRequest::default()
        };
        let _: DeleteShardResponse = coordinate(&coordinator, DELETE_SHARD, &request).await;
    };
    assert_eq!(counts().await, [0.0, 0.0]);
    for shard in 0..3 {
        new_term(shard, 1).await;
    }
    assert_eq!(counts().await, [0.0, 3.0]);
    lead(0, 1).await;
    lead(1, 1).await;
    assert_eq!(counts().await, [2.0, 1.0]);
    // One that leads, and one that doesn't
    delete(0, 1).await;
    assert_eq!(counts().await, [1.0, 1.0]);
    delete(2, 1).await;
    assert_eq!(counts().await, [1.0, 0.0]);
    new_term(0, 1).await;
    assert_eq!(counts().await, [1.0, 1.0]);
    lead(0, 1).await;
    assert_eq!(counts().await, [2.0, 0.0]);
    // A leader calls this member before the coordinator does: it has no term, and doesn't lead
    let request = TruncateRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        shard: 3,
        term: 1,
        ..TruncateRequest::default()
    };
    let refused = call::<TruncateResponse>(&coordinator, TRUNCATE, &INSTANCE, &request).await;
    refused.unwrap_err();
    assert_eq!(counts().await, [2.0, 1.0]);
    delete(3, 1).await;
    assert_eq!(counts().await, [2.0, 0.0]);
    server.close().await.unwrap();
    // The metrics are the process's, which outlive the server
    let text = oxia_metrics::gather();
    for role in ["leaders", "followers"] {
        let name = format!("oxia_server_{role}_count");
        assert_eq!(value(&text, &name, &[]), Some(0.0), "{text}");
    }
}

/// A server that leads a shard, with a follower behind the first entry of its
/// log, and takes a write and a session through its public port, serves Go's
/// metrics of it all on `/metrics`: those of the gRPC calls, of the log, of
/// the database and of its store, roble's, of the leader, of its follower and
/// of the snapshot it sends it, of the checksums, of the sessions, of the
/// shards that lead and follow, and of the clients of the assignments, and the
/// target's.
#[compio::test]
async fn test_server_serves_the_go_metrics() {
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
    seed_shard(&leader_dir, NAMESPACE, APPLIED + 1..=HEAD, APPLIED).await;
    bind_instance(&follower_dir).await;
    let mut config = config(1, &leader_dir);
    // The client of the test calls the authority `a:1`
    config.feature_flags.authority_validation = Some(false);
    let server = boot(new_server(config)).await.unwrap();
    let follower = boot(new_server(self::config(1, &follower_dir)))
        .await
        .unwrap();
    let (public, follower_port) = (server.public_port(), follower.internal_port());
    let metrics_port = server.metrics_port();
    let follower_address = format!("127.0.0.1:{follower_port}");
    let follower_label = format!("follower=\"{follower_address}\"");
    let coordinator = connect(server.internal_port());
    let to_follower = connect(follower_port);
    let new_term = NewTermRequest {
        namespace: NAMESPACE.into(),
        ..new_term_request(1)
    };
    let head: NewTermResponse = coordinate(&to_follower, NEW_TERM, &new_term).await;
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
    let pushed = start(
        &coordinator,
        PUSH_SHARD_ASSIGNMENTS,
        &INSTANCE,
        &[&assignments],
    )
    .await;
    pushed.end().await.unwrap();
    let client = connect(public);
    let write = WriteRequest {
        puts: vec![put("key", "value")],
        ..WriteRequest::default()
    };
    let headers = [("shard-id", "0"), ("namespace", NAMESPACE)];
    let written = start(&client, WRITE_STREAM, &headers, &[&write.encode_to_vec()]).await;
    assert_eq!(written.end().await.unwrap().len(), 1);
    let session = CreateSessionRequest {
        shard: 0,
        session_timeout_ms: 60_000,
        client_identity: "go-metrics".into(),
        ..CreateSessionRequest::default()
    };
    let _: CreateSessionResponse = call(&client, CREATE_SESSION, &headers[1..], &session)
        .await
        .unwrap();
    // A client of the assignments, which stays while the metrics are read
    let request = ShardAssignmentsRequest {
        namespace: NAMESPACE.into(),
        ..ShardAssignmentsRequest::default()
    };
    let request = request.encode_to_vec();
    let assigned = start(&client, GET_SHARD_ASSIGNMENTS, &[], &[&request]).await;
    assigned.next().await.unwrap();

    // The follower acknowledges the entries once it installed the snapshot,
    // and both apply the request that enabled the checksums
    let mut text = String::new();
    for round in 0.. {
        assert!(round < 1000, "no acknowledgment, or no checksum:\n{text}");
        text = get_metrics(metrics_port).await;
        let acked = value(
            &text,
            "oxia_server_follower_ack_offset_count",
            &[follower_label.as_str()],
        );
        let checksum = value(&text, "oxia_dataserver_wal_checksum_count", &SHARD);
        if acked.is_some_and(|acked| acked > HEAD as f64) && checksum.is_some() {
            break;
        }
        oxia_rt::sleep(Duration::from_millis(10)).await;
    }
    check_metrics(&text, &follower_label, &SHARD, HEAD);
    server.close().await.unwrap();
    follower.close().await.unwrap();
}

/// Checks that `text` has Go's metrics, and those of the leader of `shard`, whose
/// log ends after `head`, and of its follower.
fn check_metrics(text: &str, follower_label: &str, shard: &[&str], head: i64) {
    for (name, kind) in [
        ("grpc_server_started_total", "counter"),
        ("grpc_server_handled_total", "counter"),
        ("grpc_server_msg_received_total", "counter"),
        ("grpc_server_msg_sent_total", "counter"),
        // The log's are fanwal's, not the Go WAL's
        ("fanwal_append_bytes_bytes_total", "counter"),
        ("fanwal_append_duration_seconds", "histogram"),
        ("fanwal_disk_sync_duration_seconds", "histogram"),
        ("fanwal_cursor_read_bytes_bytes_total", "counter"),
        ("fanwal_trims_total", "counter"),
        ("fanwal_append_errors_total", "counter"),
        ("fanwal_segments", "gauge"),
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
        ("oxia_server_db_puts_count_total", shard, 1.0),
        ("oxia_server_leader_head_offset", shard, head as f64),
        ("oxia_server_leader_commit_offset", shard, head as f64),
        (
            "oxia_server_follower_ack_offset_count",
            &[follower_label, "shard=\"0\""][..],
            head as f64,
        ),
        (
            "oxia_server_snapshots_completed_count_total",
            &["namespace=\"go-metrics\"", follower_label][..],
            1.0,
        ),
        ("oxia_server_sessions_created_count_total", shard, 1.0),
        ("oxia_server_session_active_count", shard, 1.0),
        ("oxia_server_leaders_count", &[][..], 1.0),
        ("oxia_server_followers_count", &[][..], 1.0),
        (
            "oxia_server_shards_assignments_active_clients_count",
            &[][..],
            1.0,
        ),
    ] {
        let found = value(text, name, labels);
        assert!(
            found.is_some_and(|found| found >= at_least),
            "{name}: {found:?}"
        );
    }
    let roble = text.lines().any(|line| {
        line.starts_with("# TYPE ") && !line.contains(" oxia_") && !line.contains(" grpc_")
    });
    assert!(roble, "no metric of roble's:\n{text}");
}
