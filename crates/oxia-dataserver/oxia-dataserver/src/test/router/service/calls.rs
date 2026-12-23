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
use buffa::Message;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use tracing::Level;

use super::fixtures::{
    ALREADY_BOUND, BOUND, Client, FEATURES, GET_SHARD_ASSIGNMENTS, PUSH, assignments, leading,
    not_decoded, shake, shaken,
};
use crate::server::tests::fixtures::{Logs, run_alone};
use crate::slots::tests::fixtures::{
    GET_INFO, ID, TestServer, accept, answer, expected, ok, run, start,
};

/// The bytes are those of Go's server.
#[test]
fn test_internal_get_info_accepts_matching_instance_id() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 1, Some("cluster-a"), accept).await;
        let client = server.internal();
        let response = [&b"\x0a\x0d"[..], &FEATURES].concat();
        for (message, answered) in [
            (&b""[..], expected(&[&response], &ok())),
            (b"\xff", not_decoded()),
        ] {
            let (response, _send) = start(&client, GET_INFO, &[ID], &[message]).await;
            assert_eq!(answer(response).await, answered);
        }
    });
}

/// What the server logs of these calls, with Go's messages. At the debug level,
/// a new version of the assignments shows its leaders and its authorities. Go's
/// log shows the version before it too, which has a line of its own.
#[test]
fn test_calls_log() {
    if run_alone(module_path!(), "test_calls_log") {
        return;
    }
    let logs = Logs::default();
    logs.install(Level::DEBUG);
    let version = ShardAssignments {
        allowed_authorities: vec![b"b:1".to_vec(), b"a:1".to_vec()],
        ..assignments(&[("ns", &[(3, "s3"), (2, "")]), ("default", &[(1, "s1")])])
    };
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 1, None, accept).await;
        let client = server.internal();
        shake(&client, "cluster-a").await;
        let (response, _send) = start(&client, GET_INFO, &[ID], &[b""]).await;
        answer(response).await;
        let messages: [&[u8]; 2] = [&version.encode_to_vec(), b"\xff"];
        let (response, _send) = start(&client, PUSH, &[ID], &messages).await;
        answer(response).await;
        // ShardAssignmentsRequest{Namespace: "x\xff"}
        let messages = [&b"\x0a\x02x\xff"[..]];
        let (response, _send) =
            start(&server.public(), GET_SHARD_ASSIGNMENTS, &[], &messages).await;
        answer(response).await;
    });
    let logs = logs.text();
    let mut lines = logs.lines();
    for expected in [
        "INFO: Received Handshake request instance_id=cluster-a",
        "INFO: Received GetInfo request",
        "INFO: Received shard assignment request from coordinator",
        "DEBUG: Update shard assignments. assignments=Assignments { \
         leaders: {\"default\": {1: \"s1\"}, \"ns\": {2: \"\", 3: \"s3\"}}, \
         allowed_authorities: {\"a:1\", \"b:1\"}, .. }",
        "WARN: Failed to provide shards assignments updates error=rpc error: code = Internal \
         desc = error decoding the request message: unexpected end of buffer",
        r"DEBUG: Shard assignments requests namespace=x\xff",
        "WARN: Failed to add client for shards assignments notifications \
         error=oxia: namespace not found",
    ] {
        let (level, message) = expected.split_once(": ").unwrap();
        let found = lines.any(|line| line.contains(level) && line.ends_with(message));
        assert!(found, "{expected}: {logs}");
    }
}

/// The calls for no shard, from several clients at once, where a lost wake
/// would leave a call waiting: the last version that the clients get is the
/// last one that the coordinator pushed.
#[test]
fn test_calls_between_threads() {
    const VERSIONS: usize = 200;
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 2, None, accept).await;
        for expected in [BOUND, ALREADY_BOUND] {
            let answered = shake(&server.internal(), "cluster-a").await;
            assert_eq!(answered, shaken(expected));
        }
        let versions = (0..VERSIONS).map(|i| leading(&i.to_string()).encode_to_vec());
        let versions: Vec<_> = versions.collect();
        let versions: Vec<_> = versions.iter().map(Vec::as_slice).collect();
        let (response, _send) = start(&server.internal(), PUSH, &[ID], &versions).await;
        let reads = (0..8).map(|_| {
            let client = server.public();
            runtime.spawn(async move {
                // The assignments may not have arrived yet, which ends the
                // call: ask again
                let last = leading(&(VERSIONS - 1).to_string());
                loop {
                    let mut stream = Client::start_on(&client, "").await;
                    while let Some(assignments) = stream.next().await {
                        if assignments == last {
                            return;
                        }
                    }
                }
            })
        });
        let reads: Vec<_> = reads.collect();
        assert_eq!(answer(response).await, expected(&[], &ok()));
        for read in reads {
            read.await;
        }
    });
}
