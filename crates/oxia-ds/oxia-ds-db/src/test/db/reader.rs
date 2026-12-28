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

use crate::kvstore::tests::DirFs;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::Database;
use crate::tests::{NAMESPACE, get, get_value, open, poll_now, put, puts, simulate, write};

async fn value(db: &impl AsRef<DbReader<DirFs>>, key: &str) -> Option<Vec<u8>> {
    get(db, &get_value(key)).await.unwrap().value
}

/// The log flushes the writes that it trims through a weak handle, and a crash then keeps them. The
/// database closes without waiting for the weak handle, which finds nothing left to flush.
#[compio::test]
async fn a_weak_handle_flushes_the_database_while_it_is_open() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let weak = db.reader().downgrade();
        write(&mut db, &puts(vec![put("flushed", "1")]), 0)
            .await
            .unwrap();
        weak.upgrade().unwrap().flush().await.unwrap();
        write(&mut db, &puts(vec![put("lost", "1")]), 1)
            .await
            .unwrap();
        stores.fs.crash();
        std::mem::forget(db);

        let mut db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
        assert_eq!(value(&db, "flushed").await.as_deref(), Some(&b"1"[..]));
        assert_eq!(value(&db, "lost").await, None);

        let weak = db.reader().downgrade();
        write(&mut db, &puts(vec![put("lost", "1")]), 1)
            .await
            .unwrap();
        stores.fs.fail_at(1);
        let error = weak.upgrade().unwrap().flush().await.unwrap_err();
        stores.fs.stop_failing();
        assert!(error.to_string().contains("simulated failure"), "{error}");
        let _ = db.close().await;
        assert!(weak.upgrade().is_none());
    })
    .await;
}

/// A reader takes a snapshot of what the database has committed, as the leader sends it to a member that
/// is far behind.
#[compio::test]
async fn a_reader_takes_a_snapshot() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "1")]), 0).await.unwrap();
        let mut snapshot = DatabaseReader::snapshot(db.reader()).await.unwrap();
        assert!(snapshot.next().await.unwrap().is_some());
        snapshot.close().await.unwrap();
        db.close().await.unwrap();
    })
    .await;
}

/// Each read has a reader of its own: a clone of one, which allocates nothing (D39).
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn a_clone_allocates_nothing() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let (allocated, reader) = allocated_bytes(|| db.reader().clone());
        assert_eq!(allocated, 0);
        drop(reader);
        db.close().await.unwrap();
    })
    .await;
}

/// A weak handle can be upgraded until the last of the others is gone, even as it goes: the close
/// waits for the new handle too.
#[compio::test]
async fn a_close_waits_for_the_handle_that_a_weak_one_gives_meanwhile() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "1")]), 0).await.unwrap();
        let weak = db.reader().downgrade();
        let mut reading = db.reader().clone();
        let mut close = pin!(db.close());
        assert!(poll_now(close.as_mut()).is_pending());

        // The close is woken, and finds another handle, each time
        for _ in 0..3 {
            drop(reading);
            reading = weak.upgrade().unwrap();
            assert!(poll_now(close.as_mut()).is_pending());
        }
        assert_eq!(value(&reading, "a").await.as_deref(), Some(&b"1"[..]));
        drop(reading);
        close.await.unwrap();
        assert!(weak.upgrade().is_none());
    })
    .await;
}
