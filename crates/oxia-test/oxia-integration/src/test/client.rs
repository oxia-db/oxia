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

use std::num::NonZeroUsize;

use oxia_error::ProtocolError;

use super::*;
use crate::Coordinator;

#[test]
fn test_client_scan_returns_the_records_in_the_order_of_their_keys() {
    crate::test(
        "test_client_scan_returns_the_records_in_the_order_of_their_keys",
        |_| async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            let client = Client::new(&cluster);
            assert_eq!(client.scan(0).await.unwrap_err().code(), Code::Unavailable);
            Coordinator::new(&cluster).elect().await.unwrap();
            for key in ["b", "a", "c"] {
                client.write(0, key, key.as_bytes()).await.unwrap();
            }
            assert_eq!(
                records(&client.scan(0).await.unwrap()),
                ["a=a", "b=b", "c=c"]
            );
        },
    );
}

#[test]
fn test_client_stall_scan_holds_only_its_own_connection() {
    crate::test(
        "test_client_stall_scan_holds_only_its_own_connection",
        |_| async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            Coordinator::new(&cluster).elect().await.unwrap();
            let client = Client::new(&cluster);
            // Several times what the windows of a connection let through
            let large = vec![b'v'; 1024 * 1024];
            client.write(0, "k", &large).await.unwrap();

            let stalled = client.stall_scan(0).await.unwrap();
            oxia_rt::sleep(Duration::from_secs(60)).await;
            assert_eq!(client.get(0, "k").await.unwrap(), Some(large));
            let scanned = client.scan(0).await.unwrap();
            assert_eq!(stalled.read_on().await.unwrap(), scanned);
        },
    );
}

#[test]
fn test_client_keep_alive_keeps_the_records_of_its_session() {
    crate::test(
        "test_client_keep_alive_keeps_the_records_of_its_session",
        |_| async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            Coordinator::new(&cluster).elect().await.unwrap();
            let client = Client::new(&cluster);
            let session = client.create_session(0, Duration::from_secs(5));
            let session = session.await.unwrap();
            client
                .write_record(0, ephemeral("k", session))
                .await
                .unwrap();

            for _ in 0..4 {
                oxia_rt::sleep(Duration::from_secs(3)).await;
                client.keep_alive(0, session).await.unwrap();
            }
            assert_eq!(client.get(0, "k").await.unwrap(), Some(b"v".to_vec()));
            oxia_rt::sleep(Duration::from_secs(10)).await;
            assert_eq!(client.get(0, "k").await.unwrap(), None);
            let ended = client.keep_alive(0, session).await.unwrap_err();
            let ended = ProtocolError::from_status(&ended);
            assert_eq!(ended, Some(ProtocolError::SessionNotFound));
        },
    );
}

#[test]
fn test_client_close_session_ends_it_with_its_records() {
    crate::test(
        "test_client_close_session_ends_it_with_its_records",
        |_| async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            Coordinator::new(&cluster).elect().await.unwrap();
            let client = Client::new(&cluster);
            assert!(client.sessions(0).await.unwrap().is_empty());
            let mut sessions = Vec::new();
            for key in ["a", "b"] {
                let session = client.create_session(0, Duration::from_secs(60));
                let session = session.await.unwrap();
                client
                    .write_record(0, ephemeral(key, session))
                    .await
                    .unwrap();
                sessions.push(session);
            }
            assert_eq!(client.sessions(0).await.unwrap(), sessions);

            client.close_session(0, sessions[0]).await.unwrap();
            assert_eq!(client.sessions(0).await.unwrap(), sessions[1..]);
            assert_eq!(records(&client.scan(0).await.unwrap()), ["b=v"]);
            let ended = client.close_session(0, sessions[0]).await.unwrap_err();
            let ended = ProtocolError::from_status(&ended);
            assert_eq!(ended, Some(ProtocolError::SessionNotFound));
        },
    );
}

/// The put of a record of `session` at `key`.
fn ephemeral(key: &str, session: i64) -> PutRequest {
    PutRequest {
        key: key.into(),
        value: b"v".to_vec(),
        session_id: Some(session),
        ..PutRequest::default()
    }
}

/// The key and the value of each record of a scan.
fn records(scanned: &[GetResponse]) -> Vec<String> {
    let record = |record: &GetResponse| {
        let (key, value) = (record.key.as_deref(), record.value.as_deref());
        let [key, value] = [key, value].map(|bytes| bytes.unwrap().escape_ascii());
        format!("{key}={value}")
    };
    scanned.iter().map(record).collect()
}
