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
use std::time::Duration;

use roble::sim::SimFs;

use super::*;
use crate::tests::{NAMESPACE, get, get_value, open, poll_now, put, puts, simulate, write};

async fn value(db: &Db<SimFs>, key: &str) -> Option<Vec<u8>> {
    get(db, &get_value(key)).await.unwrap().value
}

/// The close waits for the read that still has a handle, and the database that opens after
/// it has every write.
#[test]
fn it_closes_once_every_other_handle_is_dropped() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "1")]), 0).await.unwrap();
        let reading = db.clone();
        assert_eq!(format!("{db:?}"), "Db { handles: 2, .. }");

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
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "1")]), 0).await.unwrap();
        let reading = db.clone();
        let mut delete = pin!(db.delete());
        assert!(poll_now(delete.as_mut()).is_pending());
        drop(reading);
        delete.await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(value(&db, "a").await, None);
        db.close().await.unwrap();
    });
}

/// The log flushes the writes that it trims through a weak handle, and a crash then keeps them. The
/// database closes without waiting for the weak handle, which finds nothing left to flush.
#[test]
fn a_weak_handle_flushes_the_database_while_it_is_open() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let weak = db.downgrade();
        write(&db, &puts(vec![put("flushed", "1")]), 0)
            .await
            .unwrap();
        weak.upgrade().unwrap().flush().await.unwrap();
        write(&db, &puts(vec![put("lost", "1")]), 1).await.unwrap();
        stores.fs.crash();
        std::mem::forget(db);

        let db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
        assert_eq!(value(&db, "flushed").await.as_deref(), Some(&b"1"[..]));
        assert_eq!(value(&db, "lost").await, None);

        let weak = db.downgrade();
        write(&db, &puts(vec![put("lost", "1")]), 1).await.unwrap();
        stores.fs.fail_at(1);
        let error = weak.upgrade().unwrap().flush().await.unwrap_err();
        stores.fs.stop_failing();
        assert!(error.to_string().contains("simulated failure"), "{error}");
        let _ = db.close().await;
        assert!(weak.upgrade().is_none());
    });
}

/// A weak handle can be upgraded until the last of the others is gone, even as it goes: the close
/// waits for the new handle too.
#[test]
fn a_close_waits_for_the_handle_that_a_weak_one_gives_meanwhile() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "1")]), 0).await.unwrap();
        let weak = db.downgrade();
        let reading = db.clone();
        let mut close = pin!(db.close());
        // Its tasks end first
        while !reading.inner.tasks.is_empty() {
            assert!(poll_now(close.as_mut()).is_pending());
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        assert!(poll_now(close.as_mut()).is_pending());

        // The close is woken, and finds another handle
        drop(reading);
        let upgraded = weak.upgrade().unwrap();
        assert!(poll_now(close.as_mut()).is_pending());
        assert_eq!(value(&upgraded, "a").await.as_deref(), Some(&b"1"[..]));
        drop(upgraded);
        close.await.unwrap();
        assert!(weak.upgrade().is_none());
    });
}

/// Two handles that close wait for each other: a bug of the caller, which is told.
#[test]
#[should_panic(expected = "one handle closes the database")]
fn two_handles_dont_both_close_it() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let other = db.clone();
        let _ = tokio::join!(db.close(), other.close());
    });
}
