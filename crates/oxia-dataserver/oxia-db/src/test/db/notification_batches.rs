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

/// Each write records the notifications of its keys in a batch of its own,
/// at its offset, with the shard and the time of the write, and for each key
/// its last notification, with the version id of its put.
#[test]
fn test_db_notifications() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let created = NotificationType::KEY_CREATED;
        let modified = NotificationType::KEY_MODIFIED;
        let version =
            |response: &WriteResponse, i: usize| Some(response.puts[i].version.version_id);
        let summaries = async |db: &Db<SimFs>, start: i64| {
            let mut reader = db.reader().notifications(start - 1);
            let batches = read_notifications(&mut reader).await.unwrap();
            batches.unwrap().iter().map(summary).collect::<Vec<_>>()
        };

        let t0 = 1000;
        write_at(&mut db, &puts(vec![put("a", "0")]), 0, t0)
            .await
            .unwrap();
        let expected = [(1, 0, t0, vec![("a".into(), created, Some(0), None)])];
        assert_eq!(summaries(&db, 0).await, expected);

        let (t1, t2) = (1001, 1002);
        let request = puts(vec![put("a", "1")]);
        let w1 = write_at(&mut db, &request, 1, t1).await.unwrap();
        let request = puts(vec![put("b", "0")]);
        let w2 = write_at(&mut db, &request, 2, t2).await.unwrap();
        let expected = [
            (
                1,
                1,
                t1,
                vec![("a".into(), modified, version(&w1, 0), None)],
            ),
            (1, 2, t2, vec![("b".into(), created, version(&w2, 0), None)]),
        ];
        assert_eq!(summaries(&db, 1).await, expected);

        // The operations of a write, in one batch
        let t3 = 1003;
        let request = WriteRequest {
            puts: vec![put("c", "0"), put("d", "0")],
            deletes: vec![delete("a")],
            ..Default::default()
        };
        let w3 = write_at(&mut db, &request, 3, t3).await.unwrap();
        let notifications = vec![
            ("a".into(), NotificationType::KEY_DELETED, None, None),
            ("c".into(), created, version(&w3, 0), None),
            ("d".into(), created, version(&w3, 1), None),
        ];
        assert_eq!(summaries(&db, 3).await, [(1, 3, t3, notifications)]);

        // The puts of a key in a write notify it once
        let t4 = 1004;
        let request = puts(vec![put("x1", "0"), put("x1", "1")]);
        let w4 = write_at(&mut db, &request, 4, t4).await.unwrap();
        let expected = [(
            1,
            4,
            t4,
            vec![("x1".into(), modified, version(&w4, 1), None)],
        )];
        assert_eq!(summaries(&db, 4).await, expected);
        db.close().await.unwrap();
    });
}

/// With the notifications disabled, a write records no batch, and a reader
/// fails.
#[test]
fn test_db_notifications_disabled() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        enable_notifications(&db, false);
        write(&mut db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        assert!(notification_batch(&db, 0).await.is_none());
        let mut reader = db.reader().notifications(-1);
        let err = read_notifications(&mut reader).await.unwrap_err();
        assert!(matches!(err, DbError::NotificationsDisabled), "{err}");
        assert_eq!(err.to_string(), "notifications disabled");
        db.close().await.unwrap();
    });
}

/// A wait ends when it is dropped, as Go's when its context is cancelled: the
/// reader waits again, and reads the batches once they are committed.
#[test]
fn test_db_notifications_cancel_wait() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let mut reader = db.reader().notifications(4);
        assert!(poll_now(reader.wait()).is_pending());
        assert!(poll_now(reader.wait()).is_pending());

        for offset in 1..=5 {
            write_notification(&mut db, offset).await;
        }
        let batches = read_notifications(&mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![5]));
        db.close().await.unwrap();
    });
}

/// A commit wakes the reader that found its batch missing, as Go's wakes one
/// between the check and the wait: the check and the wait of a reader are
/// one poll, which a commit can't come between.
#[test]
fn test_db_notifications_commit_before_waiter_parks() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let mut reader = db.reader().notifications(0);
        let wakes = Arc::new(WakeCounter::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        {
            let mut wait = pin!(reader.wait());
            assert!(wait.as_mut().poll(&mut cx).is_pending());
            write(&mut db, &puts(vec![put("b", "0")]), 1).await.unwrap();
            assert_eq!(wakes.count(), 1);
            assert!(matches!(wait.poll(&mut cx), Poll::Ready(Ok(()))));
        }
        let batches = read_notifications(&mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![1]));
        db.close().await.unwrap();
    });
}

/// Closing the database wakes the reader that waits, which fails, as Go's
/// close wakes one between the check and the wait. A reader whose batch is
/// committed fails too, once the database is closed.
#[test]
fn test_db_notifications_close_before_waiter_parks() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let mut waiting = db.reader().notifications(0);
        let mut committed = db.reader().notifications(-1);
        let wakes = Arc::new(WakeCounter::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        let mut wait = pin!(waiting.wait());
        assert!(wait.as_mut().poll(&mut cx).is_pending());

        db.close().await.unwrap();
        assert_eq!(wakes.count(), 1);
        assert!(matches!(
            wait.poll(&mut cx),
            Poll::Ready(Err(DbError::Closed))
        ));
        let Poll::Ready(Err(err)) = poll_now(committed.wait()) else {
            panic!("a reader of a closed database doesn't fail");
        };
        assert!(matches!(err, DbError::Closed), "{err}");
        assert_eq!(err.to_string(), "the database is closed");
    });
}

/// A read returns at most 100 batches, and the reader then reads the ones
/// after them.
#[test]
fn test_db_notifications_read_batch_limit() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let limit = notifications::MAX_READ_BATCHES as i64;
        let total = limit + 50;
        for offset in 0..total {
            write(&mut db, &puts(vec![put("a", "v")]), offset)
                .await
                .unwrap();
        }

        let mut reader = db.reader().notifications(-1);
        let batches = read_notifications(&mut reader).await.unwrap();
        let expected: Vec<i64> = (0..limit).collect();
        assert_eq!(batches.as_deref().map(offsets), Some(expected));
        let rest = read_notifications(&mut reader).await.unwrap();
        let expected: Vec<i64> = (limit..total).collect();
        assert_eq!(rest.as_deref().map(offsets), Some(expected));
        db.close().await.unwrap();
    });
}

/// A range deletion notifies its start, with the end of the range, and no
/// version id.
#[test]
fn test_db_notifications_delete_range() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(vec![put("a", "0"), put("b", "1"), put("c", "2")]);
        write_at(&mut db, &request, 0, 1000).await.unwrap();

        let t1 = 1001;
        let request = WriteRequest {
            delete_ranges: vec![delete_range("a", "c")],
            ..Default::default()
        };
        write_at(&mut db, &request, 1, t1).await.unwrap();
        let mut reader = db.reader().notifications(0);
        let batches = read_notifications(&mut reader).await.unwrap();
        let batches = batches.unwrap();
        let range_deleted = NotificationType::KEY_RANGE_DELETED;
        let notification = ("a".into(), range_deleted, None, Some("c".into()));
        assert_eq!(
            batches.iter().map(summary).collect::<Vec<_>>(),
            [(1, 1, t1, vec![notification])]
        );
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_notifications_read_failure() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        for offset in 0..3 {
            let keys = (0..3000).map(|i| put(format!("k-{offset}-{i:04}"), "v"));
            write(&mut db, &puts(keys.collect()), offset).await.unwrap();
        }
        db.reader.inner.kv.flush().await.unwrap();
        write(&mut db, &puts(vec![put("a", "0")]), 3).await.unwrap();
        db.reader.inner.kv.flush().await.unwrap();
        db.close().await.unwrap();

        assert_read_failures(&stores, async |db| {
            let mut reader = db.reader().notifications(-1);
            let batches = read_notifications(&mut reader).await?.unwrap();
            Ok(batches.iter().map(|batch| batch.offset).collect::<Vec<_>>())
        })
        .await;
    });
}
