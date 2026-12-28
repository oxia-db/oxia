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
use std::task::Poll;
use std::time::Duration;

use crate::kvstore::tests::DirFs;
use buffa::{Message, MessageView};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, KeyComparisonType, ListRequest, ListRequestView, PutRequest, RangeScanRequest,
    RangeScanRequestView, ReadRequest, ReadRequestView,
};
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::tests::{
    CLOSE_GRACE, NAMESPACE, Stores, get_by, get_value, index, list_range, open, poll_now, put,
    puts, scan_range, simulate, text, write,
};
use crate::{Database, DatabaseReader, Db, Gets, Keys, Records};

const RECORDS: usize = 3;

/// The bytes of a value, more than a block of a table has.
const LONG: usize = 20 * 1024;

/// How the clients read: by the keys, and through an index.
const INDEXES: [Option<&str>; 2] = [None, Some("idx")];

/// Each kind of read of all of the [records](with_records), a result at a time.
#[derive(Debug)]
enum Read {
    Gets(Box<Gets<'static, DirFs>>),
    Keys(Keys<DirFs>),
    Records(Records<DirFs>),
}

impl Read {
    /// The key of the next result, as text.
    async fn next(&mut self) -> Result<Option<String>, DbError> {
        Ok(match self {
            Read::Gets(gets) => gets.next().await?.map(|r| text(r.key.as_deref().unwrap())),
            Read::Keys(keys) => keys.next().await?.map(text),
            Read::Records(records) => {
                let record = records.next().await?;
                record.map(|r| text(r.key.as_deref().unwrap()))
            }
        })
    }

    /// Takes the results from the one at `n` on, all of them.
    async fn check_goes_on(&mut self, n: usize) {
        for i in n..RECORDS {
            assert_eq!(self.next().await.unwrap(), Some(format!("k{i}")));
        }
        assert_eq!(self.next().await.unwrap(), None);
    }

    /// Checks that the database ended it.
    async fn check_ended(&mut self) {
        for _ in 0..2 {
            let ended = self.next().await;
            assert!(matches!(ended, Err(DbError::Closed)), "{ended:?}");
        }
    }
}

/// The view of `request`, for as long as the tests run.
fn view<V: MessageView<'static>>(request: &impl Message) -> V {
    V::decode_view(request.encode_to_vec().leak()).unwrap()
}

/// A read of `db` through `index`, if any: the gets, the list or the range scan, as `kind` counts.
async fn read(db: &DbReader<DirFs>, index: Option<&str>, kind: usize) -> Result<Read, DbError> {
    let secondary_index_name = index.map(|index| index.as_bytes().to_vec());
    let first = if index.is_some() { "" } else { "k" };
    let at = |i: usize| format!("{first}{i}");
    let (start, end) = (at(0), at(RECORDS));
    Ok(match kind {
        0 => {
            let gets = (0..RECORDS).map(|i| GetRequest {
                secondary_index_name: secondary_index_name.clone(),
                ..get_by(&at(i), KeyComparisonType::CEILING)
            });
            let request = ReadRequest {
                gets: gets.collect(),
                ..Default::default()
            };
            Read::Gets(Box::new(db.read(Box::leak(Box::new(view::<
                ReadRequestView<'_>,
            >(
                &request
            ))))))
        }
        1 => {
            let request = ListRequest {
                secondary_index_name,
                ..list_range(&start, &end)
            };
            Read::Keys(db.list(&view::<ListRequestView<'_>>(&request)).await?)
        }
        _ => {
            let request = RangeScanRequest {
                secondary_index_name,
                ..scan_range(&start, &end)
            };
            let request = view::<RangeScanRequestView<'_>>(&request);
            Read::Records(db.range_scan(&request).await?)
        }
    })
}

/// Each kind of read of `db`.
async fn reads(db: &DbReader<DirFs>) -> Vec<Read> {
    let mut reads = Vec::new();
    for index in INDEXES {
        for kind in 0..3 {
            reads.push(read(db, index, kind).await.unwrap());
        }
    }
    reads
}

/// A database with the records "k0" to "k2", whose secondary keys sort as they do. Each is longer
/// than a block of a table: it takes a read of its own from the disk.
async fn with_records(stores: &Stores) -> Db<DirFs> {
    let mut db = stores.open(Encoder::Natural).await;
    let long = "x".repeat(LONG);
    let records = (0..RECORDS).map(|i| PutRequest {
        secondary_indexes: vec![index("idx", &format!("{i}{long}"))],
        ..put(format!("k{i}"), &long)
    });
    write(&mut db, &puts(records.collect()), 0).await.unwrap();
    db
}

/// Closes `db`, or deletes it.
async fn end(db: Db<DirFs>, is_deleted: bool) {
    let ended = if is_deleted {
        db.delete().await
    } else {
        db.close().await
    };
    ended.unwrap();
}

/// A database that closes, or that is deleted, ends the reads of the clients that took a result, or
/// none, and take no more: nothing runs them. It gives them a moment first.
#[compio::test]
async fn a_close_ends_the_reads_that_nobody_goes_on_with() {
    for is_deleted in [false, true] {
        simulate(async move |stores| {
            let db = with_records(&stores).await;
            let mut stopped = reads(db.reader()).await;
            for read in &mut stopped {
                assert_eq!(read.next().await.unwrap().as_deref(), Some("k0"));
            }
            stopped.extend(reads(db.reader()).await);

            let mut closing = pin!(end(db, is_deleted));
            assert!(poll_now(closing.as_mut()).is_pending());
            let closed = oxia_rt::timeout(Duration::from_secs(10), closing);
            closed.await.expect("a read holds the database");
            for mut read in stopped {
                read.check_ended().await;
            }
        })
        .await;
    }
}

/// A read whose client goes on as the database closes gets all of its results. It lets the database
/// go with the last of them, though it is still there.
#[compio::test]
async fn a_close_waits_for_the_reads_that_go_on() {
    simulate(async |mut stores| {
        stores.factory.config.close_grace = Duration::from_secs(60);
        let db = with_records(&stores).await;
        let mut going_on = reads(db.reader()).await;
        let mut closing = pin!(db.close());
        for read in &mut going_on {
            assert_eq!(read.next().await.unwrap().as_deref(), Some("k0"));
            assert!(poll_now(closing.as_mut()).is_pending());
            read.check_goes_on(1).await;
        }
        let closed = oxia_rt::timeout(Duration::from_secs(10), closing);
        closed.await.expect("a read holds the database").unwrap();
        for mut read in going_on {
            assert_eq!(read.next().await.unwrap(), None);
        }
    })
    .await;
}

/// The gets let the database go with the last result itself.
#[compio::test]
async fn the_last_get_lets_the_database_go() {
    simulate(async |mut stores| {
        stores.factory.config.close_grace = Duration::from_secs(60);
        let db = with_records(&stores).await;
        let mut gets = read(db.reader(), None, 0).await.unwrap();
        for _ in 0..RECORDS {
            assert!(gets.next().await.unwrap().is_some());
        }
        let closed = oxia_rt::timeout(Duration::from_secs(10), db.close());
        closed.await.expect("the read holds the database").unwrap();
        assert_eq!(gets.next().await.unwrap(), None);
    })
    .await;
}

/// A read that waits for the disk as the database ends the reads, wherever that is, ends as the disk
/// answers, and the close with it, though the read is still there.
#[compio::test]
async fn a_read_that_waits_for_the_disk_ends_as_it_answers() {
    simulate(async |stores| {
        with_records(&stores).await.close().await.unwrap();
        for (index, kind) in INDEXES
            .into_iter()
            .flat_map(|i| (0..3).map(move |k| (i, k)))
        {
            let mut waited = 0;
            for n in 1.. {
                let db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
                let reader = db.reader().clone();
                stores.fs.pause_at(n);
                let mut reading = Box::pin(async move {
                    let mut read = read(&reader, index, kind).await.unwrap();
                    drop(reader);
                    let mut taken = 0;
                    let ended = loop {
                        match read.next().await {
                            Ok(Some(_)) => taken += 1,
                            ended => break ended,
                        }
                    };
                    (read, taken, ended)
                });
                if let Poll::Ready((_, taken, ended)) = poll_now(reading.as_mut()) {
                    assert!(matches!((taken, ended), (RECORDS, Ok(None))));
                    db.close().await.unwrap();
                    break;
                }
                waited += 1;
                let mut closing = pin!(db.close());
                let grace = 5 * CLOSE_GRACE;
                let closed = oxia_rt::timeout(grace, closing.as_mut()).await;
                assert!(closed.is_err(), "the read has the database");

                let (_read, taken, ended) = reading.await;
                // The last of the gets has all that it needs
                let has_all = kind == 0 && taken == RECORDS;
                let is_ended = matches!(ended, Err(DbError::Closed));
                assert!(is_ended || has_all, "{index:?}, {kind}, {n}: {ended:?}");
                let closed = oxia_rt::timeout(Duration::from_secs(10), closing);
                closed.await.expect("the read holds the database").unwrap();
            }
            assert!(waited > 0, "{index:?}, {kind}: the read waits for nothing");
        }
    })
    .await;
}

/// The last get gives its result, though it waited for the disk as the database ended the reads: the
/// read has all that it needs.
#[compio::test]
async fn the_last_get_gives_its_result_as_the_database_closes() {
    simulate(async |stores| {
        with_records(&stores).await.close().await.unwrap();
        let request = ReadRequest {
            gets: vec![get_value("k0")],
            ..Default::default()
        };
        let request: ReadRequestView<'_> = view(&request);
        let db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
        let mut gets = db.reader().read(&request);
        stores.fs.pause_at(1);
        let mut last = Box::pin(gets.next());
        assert!(poll_now(last.as_mut()).is_pending());
        let mut closing = pin!(db.close());
        let closed = oxia_rt::timeout(5 * CLOSE_GRACE, closing.as_mut()).await;
        assert!(closed.is_err(), "the read has the database");

        let value = last.await.unwrap().and_then(|record| record.value.as_ref());
        assert_eq!(value.map(Vec::len), Some(LONG));
        closing.await.unwrap();
        assert!(gets.next().await.unwrap().is_none());
    })
    .await;
}

/// A read whose move is dropped halfway says that it has ended, not that it has given everything.
#[compio::test]
async fn a_read_whose_move_is_dropped_gives_nothing_more() {
    simulate(async |stores| {
        with_records(&stores).await.close().await.unwrap();
        for index in INDEXES {
            for kind in 0..3 {
                let db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
                let mut read = read(db.reader(), index, kind).await.unwrap();
                assert!(read.next().await.unwrap().is_some());
                stores.fs.pause_at(1);
                assert!(poll_now(read.next()).is_pending());
                read.check_ended().await;
                // Nothing of it is left
                let closed = oxia_rt::timeout(Duration::from_secs(10), db.close());
                closed.await.expect("the read holds the database").unwrap();
            }
        }
    })
    .await;
}

/// The database waits for a reader that is no read of a client, however long that takes. A read that
/// it gives meanwhile, once the others have ended, ends at once.
#[compio::test]
async fn a_close_waits_for_the_other_readers() {
    simulate(async |stores| {
        let db = with_records(&stores).await;
        let reader = db.reader().clone();
        let mut closing = pin!(db.close());
        let closed = oxia_rt::timeout(5 * CLOSE_GRACE, closing.as_mut()).await;
        assert!(closed.is_err(), "it doesn't wait for the reader");
        for mut read in reads(&reader).await {
            read.check_ended().await;
        }
        drop(reader);
        closing.await.unwrap();
    })
    .await;
}

/// A read takes the place of one before it, and allocates nothing for it (D39).
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn a_read_allocates_nothing_for_its_place() {
    simulate(async |stores| {
        let db = with_records(&stores).await;
        let request = ReadRequest {
            gets: vec![get_value("k0")],
            ..Default::default()
        };
        let request: ReadRequestView<'_> = view(&request);
        drop([db.reader().read(&request), db.reader().read(&request)]);
        let first = db.reader().read(&request);
        let (allocated, second) = allocated_bytes(|| db.reader().read(&request));
        assert_eq!(allocated, 0);
        let in_progress = |n| format!("gets: Places {{ taken: {n}, .. }}");
        let debug = || format!("{:?}", db.reader().inner.in_progress);
        assert!(debug().contains(&in_progress(2)), "{}", debug());
        drop(first);
        assert!(debug().contains(&in_progress(1)), "{}", debug());
        drop(second);
        db.close().await.unwrap();
    })
    .await;
}
