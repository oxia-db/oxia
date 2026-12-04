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

use buffa::{Message, MessageField};
use oxia_proto::io::oxia::proto::v1::{Notification, NotificationBatch, NotificationEntry};

use super::*;

/// The bytes of each batch are those that Go encodes, which the versions
/// before it encoded from a map of the notifications by key: the golden bytes
/// of `TestNotificationBatchGoldenBytes`. The keys are added out of order, and
/// sealing and encoding the batch again gives the same bytes.
#[test]
fn test_notification_batch_golden_bytes() {
    let created = NotificationType::KEY_CREATED;
    let modified = NotificationType::KEY_MODIFIED;
    let cases: [(i64, i64, u64, &[Add], &str); 4] = [
        (0, 0, 0, &[], ""),
        (5, 42, 1234567890, &[], "0805102a19d202964900000000"),
        (
            1,
            9,
            99,
            &[(created, b"key-b", Some(7), None)],
            "08011009196300000000000000220b0a056b65792d6212021007",
        ),
        (
            3,
            11,
            100,
            &[
                (NotificationType::KEY_DELETED, b"z", None, None),
                (modified, b"a", Some(7), None),
                (
                    NotificationType::KEY_RANGE_DELETED,
                    b"m/n/o",
                    None,
                    Some(b"range-end"),
                ),
                (created, b"", None, None),
            ],
            "0803100b19640000000000000022040a00120022090a016112040801100722160a056d2f6e2f6f120d\
             08031a0972616e67652d656e6422070a017a12020802",
        ),
    ];
    for (shard, offset, timestamp, adds, golden) in cases {
        let mut notifications = notifications(shard, offset, timestamp, adds);
        let encoded = seal_and_encode(&mut notifications);
        assert_eq!(hex(&encoded), golden, "{adds:?}");
        assert_eq!(seal_and_encode(&mut notifications), encoded, "{adds:?}");
        assert_eq!(encoded, owned(&notifications).encode_to_vec(), "{adds:?}");
    }

    // Many keys, added in reverse order: an order that isn't sorted is
    // unlikely to give the golden bytes
    let keys: Vec<String> = (0..30).map(|i| format!("key-{:04}", 9999 - i)).collect();
    let adds: Vec<Add> = keys
        .iter()
        .enumerate()
        .map(|(i, key)| (modified, key.as_bytes(), Some(i as i64), None))
        .collect();
    let mut notifications = notifications(2, 1, 1, &adds);
    let encoded = seal_and_encode(&mut notifications);
    assert_eq!(hex(&encoded), MANY_KEYS_GOLDEN);
    assert_eq!(encoded, owned(&notifications).encode_to_vec());
}

/// The golden bytes of the batch of 30 keys of
/// `TestNotificationBatchGoldenBytes`.
const MANY_KEYS_GOLDEN: &str = "\
    0802100119010000000000000022100a086b65792d3939373012040801101d22100a086b65792d3939373112\
    040801101c22100a086b65792d3939373212040801101b22100a086b65792d3939373312040801101a22100a\
    086b65792d3939373412040801101922100a086b65792d3939373512040801101822100a086b65792d393937\
    3612040801101722100a086b65792d3939373712040801101622100a086b65792d3939373812040801101522\
    100a086b65792d3939373912040801101422100a086b65792d3939383012040801101322100a086b65792d39\
    39383112040801101222100a086b65792d3939383212040801101122100a086b65792d393938331204080110\
    1022100a086b65792d3939383412040801100f22100a086b65792d3939383512040801100e22100a086b6579\
    2d3939383612040801100d22100a086b65792d3939383712040801100c22100a086b65792d39393838120408\
    01100b22100a086b65792d3939383912040801100a22100a086b65792d393939301204080110092210\
    0a086b65792d3939393112040801100822100a086b65792d3939393212040801100722100a086b65792d3939\
    393312040801100622100a086b65792d3939393412040801100522100a086b65792d39393935120408011004\
    22100a086b65792d3939393612040801100322100a086b65792d3939393712040801100222100a086b65792d\
    3939393812040801100122100a086b65792d39393939120408011000";

/// The last notification of a key supersedes the ones before it, as in
/// `TestNotificationsSealDeduplicates`: the batch is the one of a write that
/// did only the last.
#[test]
fn test_notifications_seal_deduplicates() {
    let mut notifications = Notifications::default();
    notifications.start(true, 1, 5, 100);
    notifications.modified(b"a", 7, 0);
    notifications.modified(b"b", 8, 1);
    notifications.deleted(b"a");
    let encoded = seal_and_encode(&mut notifications);

    let batch = NotificationBatch::decode_from_slice(&encoded).unwrap();
    let kinds: Vec<_> = batch
        .notifications
        .iter()
        .map(|entry| (entry.key.clone().unwrap(), entry.value.r#type))
        .collect();
    assert_eq!(
        kinds,
        [
            (b"a".to_vec(), NotificationType::KEY_DELETED.into()),
            (b"b".to_vec(), NotificationType::KEY_MODIFIED.into()),
        ]
    );

    let mut direct = Notifications::default();
    direct.start(true, 1, 5, 100);
    direct.deleted(b"a");
    direct.modified(b"b", 8, 1);
    assert_eq!(seal_and_encode(&mut direct), encoded);
}

/// The same key notified twice with the empty key, which takes no room among
/// the keys, keeps the last notification too.
#[test]
fn test_notifications_seal_keeps_last_of_empty_key() {
    let mut notifications = Notifications::default();
    notifications.start(true, 1, 5, 100);
    notifications.modified(b"", 1, 0);
    notifications.deleted(b"");
    notifications.modified(b"", 2, 1);
    seal_and_encode(&mut notifications);
    let batch = owned(&notifications);
    assert_eq!(batch.notifications.len(), 1);
    assert_eq!(batch.notifications[0].value.version_id, Some(2));
}

/// A write records no notification of an internal key, nor of a range that
/// starts with one, nor any notification at all when the notifications are
/// disabled.
#[test]
fn test_notifications_leave_out_internal_keys_and_disabled() {
    let mut notifications = Notifications::default();
    notifications.start(true, 1, 5, 100);
    notifications.modified(b"__oxia/a", 1, 0);
    notifications.deleted(b"__oxia/b");
    notifications.deleted_range(b"__oxia/c", b"__oxia/d");
    notifications.deleted_range(b"a", b"__oxia/e");
    seal_and_encode(&mut notifications);
    let keys: Vec<_> = owned(&notifications)
        .notifications
        .into_iter()
        .map(|entry| entry.key.unwrap())
        .collect();
    assert_eq!(keys, [b"a".to_vec()]);

    notifications.start(false, 1, 6, 100);
    notifications.modified(b"a", 1, 0);
    assert!(notifications.pending.is_empty());
}

/// The key of a batch is the offset in 16 hexadecimal digits, and a negative
/// offset has a sign, as Go's `%016x` formats them.
#[test]
fn test_notification_key() {
    let mut key = Vec::new();
    for (offset, digits) in [
        (0, "0000000000000000"),
        (255, "00000000000000ff"),
        (i64::MAX, "7fffffffffffffff"),
        (-1, "-000000000000001"),
        (i64::MIN, "-8000000000000000"),
    ] {
        notification_key(offset, &mut key);
        assert_eq!(key, format!("__oxia/notifications/{digits}").as_bytes());
    }
}

/// A notification to add: its type, key, version id and range end.
type Add<'a> = (NotificationType, &'a [u8], Option<i64>, Option<&'a [u8]>);

/// The notifications of a write, with `adds` added.
fn notifications(shard: i64, offset: i64, timestamp: u64, adds: &[Add]) -> Notifications {
    let mut notifications = Notifications::default();
    notifications.start(true, shard, offset, timestamp);
    for &(kind, key, version_id, key_range_last) in adds {
        notifications.add(kind, key, version_id, key_range_last);
    }
    notifications
}

/// Seals the notifications, and encodes the batch.
fn seal_and_encode(notifications: &mut Notifications) -> Vec<u8> {
    notifications.seal();
    let mut encoded = Vec::with_capacity(notifications.encoded_len());
    notifications.encode(&mut encoded);
    assert_eq!(encoded.len(), notifications.encoded_len());
    encoded
}

/// The batch of the notifications, sealed, as an owned message.
fn owned(notifications: &Notifications) -> NotificationBatch {
    let text = |range: &Range<usize>| notifications.bytes[range.clone()].to_vec();
    NotificationBatch {
        shard: notifications.shard,
        offset: notifications.offset,
        timestamp: notifications.timestamp,
        notifications: notifications
            .pending
            .iter()
            .map(|pending| NotificationEntry {
                key: Some(text(&pending.key)),
                value: MessageField::some(Notification {
                    r#type: pending.kind.into(),
                    version_id: pending.version_id,
                    key_range_last: pending.key_range_last.as_ref().map(text),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// `bytes` in hexadecimal.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
