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

use super::*;

/// A failure that the request doesn't cause leaves the request to be retried,
/// with nothing recorded: a value that fails to decode, i.e. a damaged one.
#[test]
fn test_db_failed_write_is_not_rejected() {
    Runtime::block_on_compio(|runtime| async move {
        // The key of the record that fails
        let cases = [
            (
                "put-over-damaged-value",
                puts(vec![put("x", "x")]),
                b"x".to_vec(),
            ),
            // Not in the Go test: a deletion reads the record as a put does
            (
                "delete-over-damaged-value",
                WriteRequest {
                    deletes: vec![delete("x")],
                    ..Default::default()
                },
                b"x".to_vec(),
            ),
        ];
        for (name, request, failed_key) in cases {
            let stores = Stores::new(runtime.clone(), false);
            let mut db = stores.open(Encoder::Natural).await;
            write(&mut db, &puts(vec![put("a", "a")]), 0).await.unwrap();
            // A value that is not a storage entry, at a regular key, which Go
            // writes too
            put_raw(&db, b"x", &[0x08, 0x01]).await;

            let err = write(&mut db, &request, 1).await.unwrap_err();
            assert!(
                matches!(&err, DbError::CorruptedRecord { key, .. } if *key == failed_key),
                "{name}: {err}"
            );
            assert_eq!(commit_offset(&db).await, 0, "{name}");
            db.close().await.unwrap();
        }
    })
    .expect("compio starts");
}
