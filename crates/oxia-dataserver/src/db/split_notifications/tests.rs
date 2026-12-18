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

use std::collections::BTreeMap;

use buffa::MessageView;
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    Notification, NotificationEntry, NotificationType, PutRequest, WriteRequest, WriteRequestView,
    WriteResponse,
};
use roble::sim::SimFs;

use super::*;
use crate::db::split_deferred_filter::tests::{
    apply_split_filter_step, control, partition_key_in, step_request,
};
use crate::db::split_filter::tests::{key_in_range, range, split_ranges};
use crate::db::tests::{put, read_notifications, simulate, simulate_with_wal, text};
use crate::db::{Db, DeferredSplitFilter, NoOpCallback};

#[test]
fn test_split_notifications_range() {
    let parent = range(100, 199);
    let max = u32::MAX;
    let cases = [
        ("low child", range(100, 149), Some(&parent), (0, 149)),
        ("high child", range(150, 199), Some(&parent), (150, max)),
        (
            "low child of the first shard",
            range(0, 49),
            Some(&range(0, 99)),
            (0, 49),
        ),
        (
            "high child of the last shard",
            range(200, max),
            Some(&range(100, max)),
            (200, max),
        ),
        // Without the range of the parent, a child that reaches a bound of the
        // hash space is on that side, and any other delivers everything
        ("unknown parent, first child", range(0, 49), None, (0, 49)),
        (
            "unknown parent, last child",
            range(50, max),
            None,
            (50, max),
        ),
        (
            "unknown parent, inner child",
            range(150, 199),
            None,
            (0, max),
        ),
    ];
    for (name, child, parent, expected) in cases {
        assert_eq!(
            split_notifications_range(&child, parent),
            expected,
            "{name}"
        );
    }
}

/// Follows a shard through two splits: of the whole hash space, at offset 10,
/// then of its high child, whose low child is the shard, at offset 20. Of every
/// batch, each notification is delivered by one of the three shards that
/// replace the first one.
#[test]
fn test_inherited_notifications_filter() {
    let (keys, quarters) = quarter_keys();
    let whole = range(0, u32::MAX);
    let low = range(quarters[0].min, quarters[1].max);
    let high = range(quarters[2].min, quarters[3].max);
    let split = |in_: &[InheritedNotificationsSplit], child: &HashRange, parent: &HashRange, at| {
        let (min, max) = split_notifications_range(child, Some(parent));
        closed_at(&with_split(in_, min, max), at)
    };
    let high_child = split(&[], &high, &whole, 10);
    let children = [
        ("low", split(&[], &low, &whole, 10)),
        ("high-low", split(&high_child, &quarters[2], &high, 20)),
        ("high-high", split(&high_child, &quarters[3], &high, 20)),
    ];
    let batches = [(5, keys.clone()), (15, keys.clone()), (25, keys.clone())];

    let mut delivered: BTreeMap<i64, Vec<String>> = BTreeMap::new();
    for (name, child) in &children {
        for (offset, batch_keys) in filtered(child, &batches) {
            if offset == 25 {
                // Its own batch, delivered whole
                assert_eq!(batch_keys.len(), 4, "{name}, batch at {offset}");
                continue;
            }
            if *name == "low" && offset == 15 {
                // Not a batch of the low child: it has its own at this offset
                continue;
            }
            delivered.entry(offset).or_default().extend(batch_keys);
        }
    }
    for offset in [5, 15] {
        let mut keys_of = delivered[&offset].clone();
        keys_of.sort();
        assert_eq!(keys_of, keys, "batch at {offset}");
    }

    // The shard of the third quarter delivers that quarter of the batch of the
    // first shard, and the low half of the batch of the high child
    let expected: BTreeMap<i64, Vec<String>> = [
        (5, vec![keys[2].clone()]),
        (15, keys[..3].to_vec()),
        (25, keys.clone()),
    ]
    .into();
    assert_eq!(filtered(&children[1].1, &batches), expected);
}

#[test]
fn test_inherited_notifications_filter_fails_on_corrupted_batch() {
    let in_ = with_split(&[], 0, u32::MAX);
    // A notification that doesn't decode: the field 4, of one byte, 0xff
    let data = [4 << 3 | 2, 1, 0xff];
    let mut batches = NotificationBatches::default();
    batches.push(0, data, 1);
    let err = filter(&in_, &mut batches).unwrap_err();
    assert!(
        err.to_string()
            .contains("failed to deserialize notification batch"),
        "{err}"
    );
}

#[test]
fn test_closed_at_without_split() {
    assert!(closed_at(&[], 5).is_empty());
}

/// The high child of a split delivers, of the batches it inherits, those of
/// its side of the split, until it writes its own batches, which it delivers
/// whole.
#[test]
fn test_db_inherited_notifications() {
    simulate(async |stores| {
        let child = stores.open(Encoder::Natural).await;
        let (keys, _) = quarter_keys();
        let (left, right) = split_ranges();
        let whole = range(0, u32::MAX);

        // A batch of the parent in the snapshot that seeds the child, and one
        // that the child applies after it
        write(&child, &put_keys(&keys, None), 0, false).await;
        child
            .set_deferred_split_filter(filter_of(&right, 1), Some(&whole), 0)
            .await
            .unwrap();
        write(&child, &put_keys(&keys, None), 1, true).await;
        let inherited: BTreeMap<_, _> = [(0, keys[2..].to_vec()), (1, keys[2..].to_vec())].into();
        assert_eq!(read_notified_keys(&child, 0).await, inherited);

        // The first writes of the child's own terms: the records it places by
        // their partition key can have their key outside its range
        let pk = partition_key_in(&right);
        write(&child, &put_keys(&keys, Some(&pk)), 2, false).await;
        write(&child, &put_keys(&keys[..1], Some(&pk)), 3, false).await;
        let mut expected = inherited.clone();
        expected.insert(2, keys.clone());
        expected.insert(3, keys[..1].to_vec());
        assert_eq!(read_notified_keys(&child, 0).await, expected);
        let own: BTreeMap<_, _> = [(2, keys.clone()), (3, keys[..1].to_vec())].into();
        assert_eq!(read_notified_keys(&child, 2).await, own);

        // The low child, which holds the same inherited batches, delivers the
        // others
        let (min, max) = split_notifications_range(&left, Some(&whole));
        let low_child = closed_at(&with_split(&[], min, max), 1);
        let batches = [(0, keys.clone()), (1, keys.clone())];
        let others: BTreeMap<_, _> = [(0, keys[..2].to_vec()), (1, keys[..2].to_vec())].into();
        assert_eq!(filtered(&low_child, &batches), others);

        // Recorded in the database
        child.close().await.unwrap();
        let child = stores.open(Encoder::Natural).await;
        assert_eq!(read_notified_keys(&child, 0).await, expected);
        child.close().await.unwrap();
    });
}

/// A child whose deferred filter completes before it writes records there
/// where its inherited batches end: its writes after it are its own.
#[test]
fn test_db_inherited_notifications_filter_completion() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let (keys, _) = quarter_keys();
        let (_, right) = split_ranges();
        write(&db, &put_keys(&keys, None), 0, false).await;
        db.set_deferred_split_filter(filter_of(&right, 1), Some(&range(0, u32::MAX)), 0)
            .await
            .unwrap();

        let mut offset = 1;
        while db.deferred_split_filter().is_some() {
            apply_split_filter_step(&db, offset, 1, 0).await;
            offset += 1;
        }
        write(
            &db,
            &put_keys(&keys, Some(&partition_key_in(&right))),
            offset,
            false,
        )
        .await;
        let expected: BTreeMap<_, _> = [(0, keys[2..].to_vec()), (offset, keys.clone())].into();
        assert_eq!(read_notified_keys(&db, 0).await, expected);
        db.close().await.unwrap();
    });
}

/// The low child of the high child of a split delivers, of the batches of the
/// first parent, those of the third quarter of the hash space, and of the
/// batches of the high child, those of the low three quarters.
#[test]
fn test_db_inherited_notifications_child_of_child() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let (keys, quarters) = quarter_keys();
        let (_, high) = split_ranges();

        write(&db, &put_keys(&keys, None), 0, false).await;
        db.set_deferred_split_filter(filter_of(&high, 1), Some(&range(0, u32::MAX)), 0)
            .await
            .unwrap();
        write(
            &db,
            &put_keys(&keys, Some(&partition_key_in(&high))),
            1,
            false,
        )
        .await;

        db.set_deferred_split_filter(filter_of(&quarters[2], 2), Some(&high), 0)
            .await
            .unwrap();
        let pk = partition_key_in(&quarters[2]);
        write(&db, &put_keys(&keys, Some(&pk)), 2, false).await;

        let expected: BTreeMap<_, _> = [
            (0, keys[2..3].to_vec()),
            (1, keys[..3].to_vec()),
            (2, keys.clone()),
        ]
        .into();
        assert_eq!(read_notified_keys(&db, 0).await, expected);
        db.close().await.unwrap();
    });
}

/// The batches of the parent end where the child writes its first batch: a
/// write that fails to record it leaves them open, as it records them.
#[test]
fn test_db_close_inherited_notifications_fails_when_write_fails() {
    let mut failed = 0;
    for n in 1..=10 {
        failed += simulate_with_wal(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            let (left, _) = split_ranges();
            db.set_deferred_split_filter(filter_of(&left, 1), None, 0)
                .await
                .unwrap();
            stores.fs.fail_at(n);
            let request = put_keys(&["a".to_owned()], None);
            let bytes = request.encode_to_vec();
            let result = db
                .process_write(
                    WriteRequestView::decode_view(&bytes).unwrap(),
                    0,
                    0,
                    &mut NoOpCallback,
                    &mut WriteResponse::default(),
                )
                .await;
            stores.fs.stop_failing();
            let failed = result.is_err() && is_open(&db.inherited_notifications.borrow());
            let _ = db.close().await;
            usize::from(failed)
        });
    }
    assert!(
        failed > 0,
        "no write failed to close the inherited notifications"
    );
}

/// The last step of the filter records that the batches of the parent end
/// before it: a step that fails to record it leaves the filter, and the
/// inherited batches open.
#[test]
fn test_db_process_control_request_fails_when_closing_inherited_notifications_fails() {
    let mut failed = 0;
    for n in 1..=10 {
        failed += simulate_with_wal(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            let (left, _) = split_ranges();
            db.set_deferred_split_filter(filter_of(&left, 1), None, 0)
                .await
                .unwrap();
            let filter = db.deferred_split_filter();
            stores.fs.fail_at(n);
            let result = control(&db, &step_request(100, 0), 0, &mut NoOpCallback).await;
            stores.fs.stop_failing();
            if result.is_err() {
                assert_eq!(db.deferred_split_filter(), filter);
                assert!(is_open(&db.inherited_notifications.borrow()));
            }
            let _ = db.close().await;
            usize::from(result.is_err())
        });
    }
    assert!(failed > 0, "no step failed");
}

/// A key whose hash is in each quarter of the hash space, sorted as the
/// quarters, with the quarters.
fn quarter_keys() -> (Vec<String>, Vec<HashRange>) {
    let quarter = u32::MAX / 4 + 1;
    (0..4)
        .map(|i| {
            let hash_range = range(i * quarter, i * quarter + (quarter - 1));
            let key = key_in_range(&format!("quarter-{i}-key-{{}}"), &hash_range);
            (key, hash_range)
        })
        .unzip()
}

/// The keys of the notifications of each of `batches`, of their offset, that
/// a child with `in_` delivers, sorted.
fn filtered(
    in_: &[InheritedNotificationsSplit],
    batches: &[(i64, Vec<String>)],
) -> BTreeMap<i64, Vec<String>> {
    let mut encoded = NotificationBatches::default();
    for (offset, keys) in batches {
        let batch = NotificationBatch {
            offset: *offset,
            notifications: keys
                .iter()
                .map(|key| NotificationEntry {
                    key: Some(key.as_bytes().to_vec()),
                    value: Notification {
                        r#type: NotificationType::KEY_CREATED.into(),
                        ..Notification::default()
                    }
                    .into(),
                    ..NotificationEntry::default()
                })
                .collect(),
            ..NotificationBatch::default()
        };
        encoded
            .push_encoded(*offset, &batch.encode_to_vec())
            .unwrap();
    }
    filter(in_, &mut encoded).unwrap();
    encoded
        .iter()
        .map(|(offset, bytes)| {
            let batch = NotificationBatch::decode_from_slice(bytes).unwrap();
            let mut keys: Vec<String> = batch
                .notifications
                .iter()
                .map(|entry| text(entry.key.as_deref().unwrap_or_default()))
                .collect();
            keys.sort();
            (offset, keys)
        })
        .collect()
}

/// The keys of the notifications of each batch from `start` on, sorted.
async fn read_notified_keys(db: &Db<SimFs>, start: i64) -> BTreeMap<i64, Vec<String>> {
    let mut reader = db.notifications_reader(start);
    let batches = read_notifications(db, &mut reader).await.unwrap().unwrap();
    batches
        .iter()
        .map(|batch| {
            let mut keys: Vec<String> = batch
                .notifications
                .iter()
                .map(|entry| text(entry.key.as_deref().unwrap_or_default()))
                .collect();
            keys.sort();
            (batch.offset, keys)
        })
        .collect()
}

fn put_keys(keys: &[String], partition_key: Option<&str>) -> WriteRequest {
    WriteRequest {
        puts: keys
            .iter()
            .map(|key| PutRequest {
                partition_key: partition_key.map(Into::into),
                ..put(key, key)
            })
            .collect(),
        ..WriteRequest::default()
    }
}

/// Applies `request` at `offset`, as the parent applied it if `parent`.
async fn write(db: &Db<SimFs>, request: &WriteRequest, offset: i64, parent: bool) {
    let bytes = request.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    let mut response = WriteResponse::default();
    if parent {
        db.process_split_parent_write(view, offset, 0, &mut NoOpCallback, &mut response)
            .await
            .unwrap();
    } else {
        db.process_write(view, offset, 0, &mut NoOpCallback, &mut response)
            .await
            .unwrap();
    }
}

fn filter_of(hash_range: &HashRange, parent_term: i64) -> DeferredSplitFilter {
    DeferredSplitFilter {
        min_hash: hash_range.min,
        max_hash: hash_range.max,
        parent_term,
        cursor: Vec::new(),
    }
}
