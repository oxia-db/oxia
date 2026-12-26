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

use std::pin::pin;

use oxia_key::compare::Encoder;
use roble::sim::SimFs;

use super::*;
use crate::tests::{get, get_value, poll_now, put, puts, simulate, write};
use crate::{Database, DatabaseReader};

async fn value(db: &impl AsRef<DbReader<SimFs>>, key: &str) -> Option<Vec<u8>> {
    get(db, &get_value(key)).await.unwrap().value
}

/// The close waits for the read that still has a handle, and the database that opens after
/// it has every write.
#[test]
fn it_closes_once_every_other_handle_is_dropped() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "1")]), 0).await.unwrap();
        let reading = db.reader().clone();
        assert_eq!(
            format!("{db:?}"),
            "Db { reader: DbReader { handles: 2, .. }, .. }"
        );

        let mut close = pin!(db.close());
        assert!(poll_now(close.as_mut()).is_pending());
        assert_eq!(value(&reading, "a").await.as_deref(), Some(&b"1"[..]));
        drop(reading);
        close.await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(value(&db, "a").await.as_deref(), Some(&b"1"[..]));
        db.close().await.unwrap();
    });
}

#[test]
fn it_removes_its_files_once_every_other_handle_is_dropped() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "1")]), 0).await.unwrap();
        let reading = db.reader().clone();
        let mut delete = pin!(db.delete());
        assert!(poll_now(delete.as_mut()).is_pending());
        drop(reading);
        delete.await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(value(&db, "a").await, None);
        db.close().await.unwrap();
    });
}

/// Dropped rather than closed, it lets its store go: the shard opens it again.
#[test]
fn it_opens_again_once_it_is_dropped() {
    simulate(async |stores| {
        for _ in 0..2 {
            let db = stores.open(Encoder::Natural).await;
            drop(db);
        }
        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.reader().key_sorting(), Encoder::Natural);
        db.close().await.unwrap();
    });
}
