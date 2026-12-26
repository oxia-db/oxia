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

use std::cell::Cell;
use std::pin::pin;
use std::time::Duration;

use oxia_key::compare::Encoder;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::*;
use crate::Database;
use crate::tests::{
    CLOSE_GRACE, NAMESPACE, get, get_value, open, poll_now, put, puts, simulate, write,
};

async fn value(db: &impl AsRef<DbReader<SimFs>>, key: &str) -> Option<Vec<u8>> {
    get(db, &get_value(key)).await.unwrap().value
}

/// The log flushes the writes that it trims through a weak handle, and a crash then keeps them. The
/// database closes without waiting for the weak handle, which finds nothing left to flush.
#[test]
fn a_weak_handle_flushes_the_database_while_it_is_open() {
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
    });
}

/// Each read has a reader of its own: a clone of one, which allocates nothing (D39).
#[test]
#[cfg(not(target_env = "msvc"))]
fn a_clone_allocates_nothing() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let (allocated, reader) = allocated_bytes(|| db.reader().clone());
        assert_eq!(allocated, 0);
        drop(reader);
        db.close().await.unwrap();
    });
}

/// A weak handle can be upgraded until the last of the others is gone, even as it goes: the close
/// waits for the new handle too.
#[test]
fn a_close_waits_for_the_handle_that_a_weak_one_gives_meanwhile() {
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
    });
}

/// The read of a client that takes none of its results: nothing runs it, and it has a reader.
#[derive(Default)]
struct StalledRead {
    has: RefCell<Option<(DbReader<SimFs>, EndOnClose)>>,
    ends: Cell<usize>,
}

impl StalledRead {
    fn of(db: &DbReader<SimFs>) -> Rc<Self> {
        let read = Rc::new(StalledRead::default());
        let ends = db.end_on_close(Rc::clone(&read) as Rc<dyn ReadInProgress>);
        read.has.replace(Some((db.clone(), ends)));
        read
    }
}

impl ReadInProgress for StalledRead {
    fn end(&self) {
        self.ends.set(self.ends.get() + 1);
        self.has.take();
    }
}

/// A database that closes, or that is deleted, gives the reads that asked for it a moment, then ends
/// them. It waits for the others.
#[test]
fn a_close_ends_the_reads_of_those_who_may_stop() {
    for is_deleted in [false, true] {
        simulate(async move |stores| {
            let mut db = stores.open(Encoder::Natural).await;
            write(&mut db, &puts(vec![put("a", "1")]), 0).await.unwrap();
            let reads = [StalledRead::of(db.reader()), StalledRead::of(db.reader())];
            // It ended before the close: it is not ended again
            let ended = StalledRead::of(db.reader());
            ended.has.take();
            let waited = db.reader().clone();

            let mut closing = pin!(async {
                if is_deleted {
                    db.delete().await
                } else {
                    db.close().await
                }
            });
            assert!(poll_now(closing.as_mut()).is_pending());
            assert!(reads.iter().all(|read| read.has.borrow().is_some()));
            let closed = oxia_rt::timeout(5 * CLOSE_GRACE, closing.as_mut()).await;
            assert!(closed.is_err(), "it doesn't wait for the last reader");
            for read in reads {
                assert!(read.has.borrow().is_none());
                assert_eq!(read.ends.get(), 1);
            }
            assert_eq!(ended.ends.get(), 0);
            drop(waited);
            closing.await.unwrap();
        });
    }
}

/// A read whose client still takes the results as the database closes goes on to its end.
#[test]
fn a_close_waits_for_a_read_that_goes_on() {
    simulate(async |mut stores| {
        stores.factory.config.close_grace = Duration::from_secs(60);
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(vec![put("a", "1"), put("b", "1")]);
        write(&mut db, &request, 0).await.unwrap();
        let read = StalledRead::of(db.reader());
        let mut closing = pin!(db.close());
        assert!(poll_now(closing.as_mut()).is_pending());

        let (reader, ends) = read.has.take().unwrap();
        for key in ["a", "b"] {
            assert_eq!(value(&reader, key).await.as_deref(), Some(&b"1"[..]));
        }
        drop((reader, ends));
        closing.await.unwrap();
        assert_eq!(read.ends.get(), 0);
    });
}

/// A read that is to end takes the place of one before it, and allocates nothing (D39).
#[test]
#[cfg(not(target_env = "msvc"))]
fn a_read_that_is_to_end_allocates_nothing() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let read = Rc::new(StalledRead::default());
        let end_on_close = || {
            let read = Rc::clone(&read) as Rc<dyn ReadInProgress>;
            db.reader().end_on_close(read)
        };
        drop([end_on_close(), end_on_close()]);
        let first = end_on_close();
        let (allocated, second) = allocated_bytes(end_on_close);
        assert_eq!(allocated, 0);
        assert!(format!("{first:?}").contains("InProgress { reads: 2 }"));
        drop(first);
        assert!(format!("{second:?}").contains("InProgress { reads: 1 }"));
        drop(second);
        db.close().await.unwrap();
        assert_eq!(read.ends.get(), 0);
    });
}
