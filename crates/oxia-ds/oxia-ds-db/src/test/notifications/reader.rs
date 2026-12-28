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
use oxia_key::compare::Encoder;

use super::*;
use crate::tests::{batch_key, enable_notifications, poll_now, simulate, write_notification};
use crate::{Database, DatabaseReader, INVALID_OFFSET};

/// The offsets of the next batches of `reader`.
async fn next(reader: &mut NotificationsReader<DirFs>) -> Result<Vec<i64>, DbError> {
    let batches = reader.next().await?;
    Ok(batches.iter().map(|(offset, _)| offset).collect())
}

/// A reader gives the batches after its offset, then waits for the next one.
#[compio::test]
async fn a_reader_gives_the_batches_after_its_offset() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        for offset in 0..3 {
            write_notification(&mut db, offset).await;
        }
        let mut reader = db.reader().notifications(0);
        assert_eq!(next(&mut reader).await.unwrap(), [1, 2]);
        assert_eq!(reader.batches().len(), 2);

        let mut waiting = pin!(next(&mut reader));
        assert!(poll_now(waiting.as_mut()).is_pending());
        write_notification(&mut db, 3).await;
        assert_eq!(waiting.await.unwrap(), [3]);

        let mut all = db.reader().notifications(INVALID_OFFSET);
        assert_eq!(next(&mut all).await.unwrap(), [0, 1, 2, 3]);
        db.close().await.unwrap();
    })
    .await;
}

/// A reader whose batches are gone before it reads them, as those that a range deletion covers,
/// waits for the next one.
#[compio::test]
async fn a_reader_waits_again_when_its_batches_are_gone() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write_notification(&mut db, 0).await;
        let mut batch = db.reader.inner.kv.write_batch();
        batch.delete(&batch_key(0)).unwrap();
        batch.commit().await.unwrap();

        let mut reader = db.reader().notifications(INVALID_OFFSET);
        let mut waiting = pin!(next(&mut reader));
        assert!(poll_now(waiting.as_mut()).is_pending());
        write_notification(&mut db, 1).await;
        assert_eq!(waiting.await.unwrap(), [1]);
        db.close().await.unwrap();
    })
    .await;
}

/// A database closes without waiting for its readers, which end: the one that waits, and the one
/// that comes later.
#[compio::test]
async fn a_reader_ends_once_the_database_is_closed() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write_notification(&mut db, 0).await;
        let mut waiting = db.reader().notifications(0);
        let mut reader = db.reader().notifications(INVALID_OFFSET);
        let (waited, closed) = tokio::join!(next(&mut waiting), db.close());
        closed.unwrap();
        assert!(matches!(waited, Err(DbError::Closed)), "{waited:?}");
        let read = next(&mut reader).await;
        assert!(matches!(read, Err(DbError::Closed)), "{read:?}");
        let read = reader.read().await;
        assert!(matches!(read, Err(DbError::Closed)), "{read:?}");
    })
    .await;
}

/// Without notifications, a reader fails, rather than wait for one that never comes.
#[compio::test]
async fn a_reader_fails_while_the_notifications_are_disabled() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        enable_notifications(&db, false);
        let mut reader = db.reader().notifications(INVALID_OFFSET);
        let read = next(&mut reader).await;
        assert!(
            matches!(read, Err(DbError::NotificationsDisabled)),
            "{read:?}"
        );
        enable_notifications(&db, true);
        write_notification(&mut db, 0).await;
        assert_eq!(next(&mut reader).await.unwrap(), [0]);
        db.close().await.unwrap();
    })
    .await;
}
