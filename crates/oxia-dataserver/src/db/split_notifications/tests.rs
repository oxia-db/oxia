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

use oxia_proto::io::oxia::proto::v1::{Notification, NotificationEntry, NotificationType};

use super::*;
use crate::db::tests::text;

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
