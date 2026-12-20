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

use oxia_proto::io::oxia::proto::v1::{DeleteRequest, NotificationType, PutRequest, WriteRequest};

use super::fixtures::{
    apply, in_child, new_split_child_db, session_metadata, split_child_records, split_keys_with,
    stored,
};
use crate::controller::lead::leader_controller::tests::simulate;
use crate::controller::lead::tests::session_of;
use crate::db::tests::{notification_batch, text};

#[test]
fn test_session_delete_deferred_split_filter_notifications() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        let mut write = split_child_records(5, &left, &right);
        let other_session = 6;
        let (other_left, other_right) = split_keys_with("other-{}", 1);
        write.puts.push(PutRequest {
            key: session_of(other_session),
            value: session_metadata(),
            ..PutRequest::default()
        });
        for key in [&other_left[0], &other_right[0]] {
            write.puts.push(PutRequest {
                key: key.as_bytes().to_vec(),
                value: b"v".to_vec(),
                session_id: Some(other_session),
                ..PutRequest::default()
            });
        }
        let db = new_split_child_db(&env, &write).await;
        db.enable_notifications(true);

        let end_session = |id| WriteRequest {
            deletes: vec![DeleteRequest {
                key: session_of(id),
                ..DeleteRequest::default()
            }],
            ..WriteRequest::default()
        };
        apply(&db, &end_session(other_session), 2, true).await;
        apply(&db, &end_session(5), 3, false).await;

        let deleted = async |offset| {
            let batch = notification_batch(&db, offset).await.unwrap();
            let mut keys: Vec<String> = batch
                .notifications
                .iter()
                .inspect(|entry| {
                    assert_eq!(
                        entry.value.r#type.as_known(),
                        Some(NotificationType::KEY_DELETED)
                    );
                })
                .map(|entry| text(entry.key.as_deref().unwrap()))
                .collect();
            keys.sort();
            keys
        };
        let mut parent_deleted = vec![other_left[0].clone(), other_right[0].clone()];
        parent_deleted.sort();
        assert_eq!(deleted(2).await, parent_deleted);
        let mut expected: Vec<String> = write
            .puts
            .iter()
            .filter(|put| put.session_id == Some(5) && in_child(&put.key))
            .map(|put| text(&put.key))
            .collect();
        expected.sort();
        assert_eq!(deleted(3).await, expected);

        for put in write.puts.iter().filter(|put| put.session_id.is_some()) {
            assert!(!stored(&db, &put.key).await, "{}", text(&put.key));
        }
        db.close().await.unwrap();
    });
}
