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

use super::fixtures::{new_split_child_db, session_put, split_child_records, split_keys_with};
use crate::Database;
use crate::tests::{
    enable_notifications, key_exists, notification_batch, put, session_of, simulate, text, write,
    write_of_parent,
};

#[compio::test]
async fn test_session_delete_deferred_split_filter_notifications() {
    simulate(async |stores| {
        let (left, right) = split_keys_with("key-{}", 5);
        let mut records = split_child_records(5, &left, &right);
        let other_session = 6;
        let (other_left, other_right) = split_keys_with("other-{}", 1);
        records.puts.push(session_put(other_session));
        for key in [&other_left[0], &other_right[0]] {
            records.puts.push(PutRequest {
                session_id: Some(other_session),
                ..put(key, "v")
            });
        }
        let mut db = new_split_child_db(&stores, &records).await;
        enable_notifications(&db, true);

        let end_session = |id| WriteRequest {
            deletes: vec![DeleteRequest {
                key: session_of(id),
                ..DeleteRequest::default()
            }],
            ..WriteRequest::default()
        };
        write_of_parent(&mut db, &end_session(other_session), 2).await;
        write(&mut db, &end_session(5), 3).await.unwrap();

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
        let mut expected: Vec<String> = records
            .puts
            .iter()
            .filter(|put| put.session_id == Some(5))
            .map(|put| text(&put.key))
            .filter(|key| left.contains(key))
            .collect();
        expected.sort();
        assert_eq!(deleted(3).await, expected);

        for put in records.puts.iter().filter(|put| put.session_id.is_some()) {
            assert!(!key_exists(&db, &put.key).await, "{}", text(&put.key));
        }
        db.close().await.unwrap();
    })
    .await;
}
