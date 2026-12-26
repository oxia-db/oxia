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

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, PutRequest, Status, WriteRequest};
use oxia_proto::replication::Feature;
use oxia_rt::Runtime;

use crate::Database;
use crate::sec_indexes::tests::*;
use crate::tests::{
    Stores, index, index_key_of, keys, put, put_statuses, puts, session_of, text, write,
};

/// With FEATURE_SECONDARY_INDEX_NAME_VALIDATION, a put fails with
/// INVALID_ARGUMENT if the name of one of its indexes has a '/'.
#[test]
fn test_secondary_index_name_validation() {
    let cases = [
        (
            "validation disabled",
            false,
            vec![index("tenant/users", "")],
            Status::OK,
        ),
        ("no indexes", true, vec![], Status::OK),
        (
            "valid index name",
            true,
            vec![index("tenant", "users/email")],
            Status::OK,
        ),
        (
            "invalid index name",
            true,
            vec![index("tenant/users", "email")],
            Status::INVALID_ARGUMENT,
        ),
        (
            "invalid later index name",
            true,
            vec![index("tenant", "email"), index("tenant/users", "email")],
            Status::INVALID_ARGUMENT,
        ),
    ];
    Runtime::block_on_compio(|runtime| async move {
        for (name, enabled, secondary_indexes, expected) in cases {
            let stores = Stores::new(runtime.clone(), false);
            let mut db = stores.open(Encoder::Natural).await;
            if enabled {
                db.reader
                    .inner
                    .enable_feature(Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION);
            }
            let request = PutRequest {
                secondary_indexes,
                ..put("a", "v")
            };
            let response = write(&mut db, &puts(vec![request]), 0).await.unwrap();
            assert_eq!(put_statuses(&response), [expected], "{name}");
            db.close().await.unwrap();
        }
    })
    .expect("compio starts");
}

/// The end of a session deletes the entries of the indexes of its ephemeral
/// records with FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, and leaves them
/// otherwise, which the lists through the indexes return. The test reads the
/// entries from the store too. The session is the key of the session that the
/// session manager writes, without the manager.
#[test]
fn test_secondary_indices_session_end() {
    Runtime::block_on_compio(|runtime| async move {
        let entry = |name, secondary_key, key: &[u8]| text(&index_key_of(key, name, secondary_key));
        let cases = [
            (
                "feature enabled",
                vec![Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP],
                vec![entry("my-idx", "1", b"/persistent")],
                vec!["/persistent"],
                vec![],
            ),
            (
                "feature disabled",
                vec![],
                vec![
                    entry("my-idx", "0", b"/ephemeral"),
                    entry("my-idx", "1", b"/persistent"),
                    entry("other-idx", "0", b"/ephemeral"),
                ],
                vec!["/ephemeral", "/persistent"],
                vec!["/ephemeral"],
            ),
        ];
        for (name, features, entries, my_index, other_index) in cases {
            let stores = Stores::new(runtime.clone(), false);
            let mut db = stores.open(Encoder::Hierarchical).await;
            for &feature in &features {
                db.reader.inner.enable_feature(feature);
            }
            let session = session_of(SESSION_ID);
            let setup = puts(vec![put(&session, "")]);
            write(&mut db, &setup, 0).await.unwrap();
            let request = puts(vec![
                PutRequest {
                    session_id: Some(SESSION_ID),
                    secondary_indexes: vec![index("my-idx", "0"), index("other-idx", "0")],
                    ..put("/ephemeral", "0")
                },
                PutRequest {
                    secondary_indexes: vec![index("my-idx", "1")],
                    ..put("/persistent", "1")
                },
            ]);
            let response = write(&mut db, &request, 1).await.unwrap();
            assert_eq!(put_statuses(&response), [Status::OK; 2], "{name}");
            let end = WriteRequest {
                deletes: vec![DeleteRequest {
                    key: session,
                    ..Default::default()
                }],
                ..Default::default()
            };
            write(&mut db, &end, 2).await.unwrap();

            // The ephemeral record goes with its session
            let mut expected = entries;
            expected.push("/persistent".to_string());
            expected.sort();
            assert_eq!(keys(&db).await, expected, "{name}");
            let list = |index| list_request(Some(index), "", b"\xff", false);
            assert_eq!(list_index(&db, &list("my-idx")).await, my_index, "{name}");
            assert_eq!(
                list_index(&db, &list("other-idx")).await,
                other_index,
                "{name}"
            );
            db.close().await.unwrap();
        }
    })
    .expect("compio starts");
}
