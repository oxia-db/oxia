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
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    Notification, NotificationBatch, NotificationEntry, NotificationType, PutRequest, WriteRequest,
    WriteRequestView, WriteResponse,
};
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::split::deferred_filter::tests::{
    apply_split_filter_step, control, partition_key_in, step_request,
};
use crate::split::filter::tests::split_ranges;
use crate::tests::{Stores, put, read_notifications, simulate, text};
use crate::{Db, DeferredSplitFilter, NoOpCallback};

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
                assert_eq!(batch_keys.len(), 4, "{name}, batch at {offset}");
                continue;
            }
            if *name == "low" && offset == 15 {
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

/// An inherited batch is filtered whatever the number of the notifications
/// that it carries, as Go decodes it with no limit on them. Not in the Go
/// tests.
#[test]
fn test_inherited_notifications_filter_batches_of_any_size() {
    let in_ = with_split(&[], 0, u32::MAX);
    // More notifications, empty, than buffa decodes by default
    let notifications = buffa::DEFAULT_ELEMENT_MEMORY_LIMIT / size_of::<NotificationEntry>() + 1;
    let mut batches = NotificationBatches::default();
    batches.push(0, [0x22, 0x00].repeat(notifications), notifications);

    filter(&in_, &mut batches).unwrap();
    assert_eq!(batches.notifications(), notifications);
}

#[test]
fn test_inherited_notifications_filter_without_split() {
    let (keys, _) = quarter_keys();
    let batches = [(5, keys.clone())];
    assert_eq!(filtered(&[], &batches), batches.into());
}

#[test]
fn test_inherited_notifications_filter_keeps_own_batches() {
    let (keys, _) = quarter_keys();
    let in_ = closed_at(&with_split(&[], 0, 0), 10);
    let batches = [(15, keys.clone()), (25, keys.clone())];
    assert_eq!(filtered(&in_, &batches), batches.into());
}

#[test]
fn test_inherited_notifications_filter_keeps_batch_in_range() {
    let (keys, _) = quarter_keys();
    let in_ = closed_at(&with_split(&[], 0, u32::MAX), 10);
    let batches = [(5, keys.clone()), (15, keys.clone())];
    assert_eq!(filtered(&in_, &batches), batches.into());
}

#[test]
fn test_is_open() {
    let in_ = with_split(&[], 0, u32::MAX);
    assert!(is_open(&in_));
    assert!(!is_open(&closed_at(&in_, 10)));
    assert!(!is_open(&[]));
}

#[test]
fn test_closed_at_without_split() {
    assert!(closed_at(&[], 5).is_empty());
}

#[test]
fn test_db_inherited_notifications() {
    simulate(async move |stores| {
        let child = stores.open(Encoder::Natural).await;
        let (keys, _) = quarter_keys();
        let (left, right) = split_ranges();
        let whole = range(0, u32::MAX);

        write(&child, &put_keys(&keys, None), 0, false).await;
        child
            .set_deferred_split_filter(filter_of(&right, 1), Some(&whole), 0)
            .await
            .unwrap();
        write(&child, &put_keys(&keys, None), 1, true).await;
        let inherited: BTreeMap<_, _> = [(0, keys[2..].to_vec()), (1, keys[2..].to_vec())].into();
        assert_eq!(read_notified_keys(&child, 0).await, inherited);

        let pk = partition_key_in(&right);
        write(&child, &put_keys(&keys, Some(&pk)), 2, false).await;
        write(&child, &put_keys(&keys[..1], Some(&pk)), 3, false).await;
        let mut expected = inherited.clone();
        expected.insert(2, keys.clone());
        expected.insert(3, keys[..1].to_vec());
        assert_eq!(read_notified_keys(&child, 0).await, expected);
        let own: BTreeMap<_, _> = [(2, keys.clone()), (3, keys[..1].to_vec())].into();
        assert_eq!(read_notified_keys(&child, 2).await, own);

        let (min, max) = split_notifications_range(&left, Some(&whole));
        let low_child = closed_at(&with_split(&[], min, max), 1);
        let batches = [(0, keys.clone()), (1, keys.clone())];
        let others: BTreeMap<_, _> = [(0, keys[..2].to_vec()), (1, keys[..2].to_vec())].into();
        assert_eq!(filtered(&low_child, &batches), others);

        child.close().await.unwrap();
        let child = stores.open(Encoder::Natural).await;
        assert_eq!(read_notified_keys(&child, 0).await, expected);
        child.close().await.unwrap();
    });
}

#[test]
fn test_db_inherited_notifications_filter_completion() {
    simulate(async move |stores| {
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

#[test]
fn test_db_inherited_notifications_child_of_child() {
    simulate(async move |stores| {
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

#[test]
fn test_db_close_inherited_notifications_fails_when_write_fails() {
    Runtime::block_on_compio(|runtime| async move {
        let mut failures = 0;
        for n in 1..=10 {
            let stores = Stores::new(runtime.clone(), true);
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
            failures += usize::from(failed);
        }
        assert!(
            failures > 0,
            "no write failed to close the inherited notifications"
        );
    })
    .expect("compio starts");
}

#[test]
fn test_db_process_control_request_fails_when_closing_inherited_notifications_fails() {
    Runtime::block_on_compio(|runtime| async move {
        let mut failures = 0;
        for n in 1..=10 {
            let stores = Stores::new(runtime.clone(), true);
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
            failures += usize::from(result.is_err());
        }
        assert!(failures > 0, "no step failed");
    })
    .expect("compio starts");
}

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

fn range(min: u32, max: u32) -> HashRange {
    HashRange {
        min,
        max,
        ..HashRange::default()
    }
}

fn key_in_range(format: &str, hash_range: &HashRange) -> String {
    (0..1000)
        .map(|i| format.replace("{}", &i.to_string()))
        .find(|key| (hash_range.min..=hash_range.max).contains(&xxh332(key.as_bytes())))
        .expect("no key in range")
}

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
