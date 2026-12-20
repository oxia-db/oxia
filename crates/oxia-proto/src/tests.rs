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

use std::fmt::Debug;

use buffa::{Message, MessageField, MessageName, MessageView, ViewEncode};
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use crate::io::oxia::proto::v1::__buffa::view::NotificationBatchView;
use crate::io::oxia::proto::v1::{
    DeleteRangeRequest, DeleteRequest, KeySorting, Notification, NotificationBatch,
    NotificationEntry, NotificationType, PutRequest, SecondaryIndex, WriteRequest,
};
use crate::proto::__buffa::oneof::{control_request, log_entry_value};
use crate::proto::__buffa::view::{LogEntryValueView, SessionMetadataView, StorageEntryView};
use crate::proto::{
    ControlRequest, FeatureEnableRequest, LogEntryValue, RecordChecksumRequest, SessionMetadata,
    SplitFilterRequest, StorageEntry, WriteRequests,
};
use crate::replication::__buffa::view::LogEntryView;
use crate::replication::{Feature, KeySortingType, LogEntry};

/// The messages that a data server keeps in its log and its database, as the Go
/// code encodes them, written by `TestStoredMessagesGolden` in `proto_test.go`.
const GOLDEN: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../common/proto/testdata/stored_messages.golden"
));

/// A line of [`GOLDEN`]: the message's full name, the case, and its encoding.
type Golden = (&'static str, &'static str, Vec<u8>);

/// The messages of `TestStoredMessagesGolden` encode to the bytes that Go
/// writes, and decode from them, both as owned messages and as views.
#[test]
fn test_stored_messages_golden() {
    let golden = golden();
    let mut lines = golden.iter();
    check_golden::<_, StorageEntryView>(&mut lines, storage_entries());
    check_golden::<_, SessionMetadataView>(&mut lines, session_metadata());
    check_golden::<_, NotificationBatchView>(&mut lines, notification_batches());
    check_golden::<_, LogEntryView>(&mut lines, log_entries());
    check_golden::<_, LogEntryValueView>(&mut lines, log_entry_values());
    assert_eq!(lines.next(), None);
}

/// The golden messages whose view allocates when it decodes, and at most how
/// many bytes: it allocates for each repeated field that has elements, and
/// again each time it grows, as a `Vec` does, for each message field and each
/// message of a oneof that is set, which a view boxes, and for unknown fields.
/// Each bound is what the view allocates rounded up to a power of two, to leave
/// room for a change of the size of a view, not for another allocation. The
/// other views don't allocate.
#[cfg(not(target_env = "msvc"))]
const VIEW_DECODE_BYTES: [(&str, &str, u64); 9] = [
    ("proto.StorageEntry", "full", 256),
    ("proto.StorageEntry", "non-utf8", 256),
    ("proto.StorageEntry", "unknown-field", 512),
    ("io.oxia.proto.v1.NotificationBatch", "entries", 1024),
    ("proto.LogEntryValue", "requests", 2048),
    ("proto.LogEntryValue", "requests-empty", 64),
    ("proto.LogEntryValue", "feature-enable", 128),
    ("proto.LogEntryValue", "record-checksum", 64),
    ("proto.LogEntryValue", "split-filter", 64),
];

/// Encoding a stored message into a buffer with room for it allocates nothing,
/// from its view or its owned message. Decoding a view allocates as
/// [`VIEW_DECODE_BYTES`] says, which D41 accepts for now.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_stored_messages_allocations() {
    for (message, case, encoding) in &golden() {
        let counted = match *message {
            "proto.StorageEntry" => count_allocated_bytes::<StorageEntryView>(encoding),
            "proto.SessionMetadata" => count_allocated_bytes::<SessionMetadataView>(encoding),
            "io.oxia.proto.v1.NotificationBatch" => {
                count_allocated_bytes::<NotificationBatchView>(encoding)
            }
            "replication.LogEntry" => count_allocated_bytes::<LogEntryView>(encoding),
            "proto.LogEntryValue" => count_allocated_bytes::<LogEntryValueView>(encoding),
            other => panic!("no type for {other}"),
        };
        let decode = VIEW_DECODE_BYTES
            .iter()
            .find(|(m, c, _)| (m, c) == (message, case))
            .map_or(0..=0, |&(_, _, n)| 1..=n);
        let (decoded, encoded) = counted;
        assert!(decode.contains(&decoded), "{message} {case}: {decoded}");
        assert_eq!(encoded, 0, "{message} {case}");
    }
}

#[test]
fn test_key_sorting_type_to_key_sorting() {
    assert_eq!(
        KeySortingType::NATURAL.to_key_sorting(),
        KeySorting::KEY_SORTING_NATURAL
    );
    assert_eq!(
        KeySortingType::HIERARCHICAL.to_key_sorting(),
        KeySorting::KEY_SORTING_HIERARCHICAL
    );
    // The data servers keep the keys in hierarchical order when the key sorting is not set
    assert_eq!(
        KeySortingType::UNKNOWN.to_key_sorting(),
        KeySorting::KEY_SORTING_HIERARCHICAL
    );
}

/// How many bytes decoding `encoding` as a view allocates, and encoding the
/// view and its owned message back.
#[cfg(not(target_env = "msvc"))]
fn count_allocated_bytes<'a, V>(encoding: &'a [u8]) -> (u64, u64)
where
    V: MessageView<'a> + ViewEncode<'a>,
{
    let (decode, view) = allocated_bytes(|| V::decode_view(encoding));
    let view = view.unwrap();
    let owned = view.to_owned_message().unwrap();
    let mut buffer = Vec::with_capacity(encoding.len());
    let (encode, ()) = allocated_bytes(|| {
        view.encode(&mut buffer);
        buffer.clear();
        owned.encode(&mut buffer);
    });
    (decode, encode)
}

/// Checks the next lines of the golden file against `cases`, in the same
/// order.
fn check_golden<'a, M, V>(lines: &mut impl Iterator<Item = &'a Golden>, cases: Vec<(&str, M)>)
where
    M: Message + MessageName + Debug,
    V: MessageView<'a, Owned = M> + ViewEncode<'a>,
{
    for (case, expected) in cases {
        let (message, golden_case, encoding) = lines.next().expect("a line for each case");
        assert_eq!((*message, *golden_case), (M::FULL_NAME, case));
        assert_eq!(&expected.encode_to_vec(), encoding, "{message} {case}");
        assert_eq!(
            M::decode_from_slice(encoding).as_ref(),
            Ok(&expected),
            "{message} {case}"
        );
        let view = V::decode_view(encoding).unwrap();
        assert_eq!(
            view.to_owned_message().as_ref(),
            Ok(&expected),
            "{message} {case}"
        );
        let mut encoded = Vec::new();
        view.encode(&mut encoded);
        assert_eq!(&encoded, encoding, "{message} {case}");
    }
}

/// The lines of [`GOLDEN`].
fn golden() -> Vec<Golden> {
    GOLDEN
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let mut columns = line.split(' ');
            let mut next = || columns.next().expect("three columns");
            let (message, case) = (next(), next());
            let encoding = match next() {
                "-" => Vec::new(),
                hex => unhex(hex),
            };
            (message, case, encoding)
        })
        .collect()
}

fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

/// As `secondaryIndexes` in the Go test.
fn secondary_indexes() -> Vec<SecondaryIndex> {
    vec![
        SecondaryIndex {
            index_name: b"by-owner".to_vec(),
            secondary_key: b"alice".to_vec(),
            ..Default::default()
        },
        SecondaryIndex {
            index_name: b"by-owner".to_vec(),
            secondary_key: b"\xff\xfe".to_vec(),
            ..Default::default()
        },
    ]
}

fn storage_entries() -> Vec<(&'static str, StorageEntry)> {
    let full = StorageEntry {
        value: b"value".to_vec(),
        version_id: 7,
        modifications_count: 3,
        creation_timestamp: 1_700_000_000_000,
        modification_timestamp: 1_700_000_000_001,
        session_id: Some(42),
        client_identity: Some(b"client-1".to_vec()),
        partition_key: Some(b"partition".to_vec()),
        secondary_indexes: secondary_indexes(),
        ..Default::default()
    };
    // Field 100, a varint, which no version of StorageEntry has
    let mut with_unknown_field = full.encode_to_vec();
    with_unknown_field.extend_from_slice(&[0xa0, 0x06, 0x01]);
    let with_unknown_field = StorageEntry::decode_from_slice(&with_unknown_field).unwrap();
    vec![
        ("empty", StorageEntry::default()),
        ("full", full),
        (
            "optional-zero",
            StorageEntry {
                session_id: Some(0),
                client_identity: Some(Vec::new()),
                partition_key: Some(Vec::new()),
                ..Default::default()
            },
        ),
        (
            "negative",
            StorageEntry {
                version_id: -1,
                modifications_count: i64::MIN,
                ..Default::default()
            },
        ),
        (
            "max",
            StorageEntry {
                version_id: i64::MAX,
                creation_timestamp: u64::MAX,
                modification_timestamp: u64::MAX,
                ..Default::default()
            },
        ),
        (
            "non-utf8",
            StorageEntry {
                value: vec![0xff],
                client_identity: Some(vec![0xff]),
                partition_key: Some(vec![0xc3, 0x28]),
                secondary_indexes: vec![SecondaryIndex {
                    index_name: vec![0xff],
                    secondary_key: vec![0xfe],
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
        ("unknown-field", with_unknown_field),
    ]
}

fn session_metadata() -> Vec<(&'static str, SessionMetadata)> {
    vec![
        ("empty", SessionMetadata::default()),
        (
            "full",
            SessionMetadata {
                timeout_ms: 30_000,
                identity: b"client-1".to_vec(),
                ..Default::default()
            },
        ),
    ]
}

fn notification_batches() -> Vec<(&'static str, NotificationBatch)> {
    let entry = |key: &[u8], value: Option<Notification>| NotificationEntry {
        key: Some(key.to_vec()),
        value: value.map_or_else(MessageField::none, MessageField::some),
        ..Default::default()
    };
    let notification = |r#type: NotificationType| Notification {
        r#type: r#type.into(),
        ..Default::default()
    };
    vec![
        (
            "confirmation",
            NotificationBatch {
                shard: 1,
                offset: 5,
                ..Default::default()
            },
        ),
        (
            "entries",
            NotificationBatch {
                shard: 2,
                offset: 1024,
                timestamp: 1_700_000_000_000,
                notifications: vec![
                    entry(
                        b"",
                        Some(Notification {
                            version_id: Some(0),
                            ..notification(NotificationType::KEY_CREATED)
                        }),
                    ),
                    entry(
                        b"a",
                        Some(Notification {
                            version_id: Some(3),
                            ..notification(NotificationType::KEY_MODIFIED)
                        }),
                    ),
                    entry(b"b", Some(notification(NotificationType::KEY_DELETED))),
                    entry(
                        b"c",
                        Some(Notification {
                            key_range_last: Some(b"d".to_vec()),
                            ..notification(NotificationType::KEY_RANGE_DELETED)
                        }),
                    ),
                    entry(b"\xff", Some(Notification::default())),
                    entry(b"\xff\xff", None),
                ],
                ..Default::default()
            },
        ),
    ]
}

fn log_entries() -> Vec<(&'static str, LogEntry)> {
    vec![
        ("empty", LogEntry::default()),
        (
            "full",
            LogEntry {
                term: 3,
                offset: 1024,
                value: b"value".to_vec(),
                timestamp: 1_700_000_000_000,
                ..Default::default()
            },
        ),
        (
            "negative",
            LogEntry {
                term: -1,
                offset: -1,
                ..Default::default()
            },
        ),
    ]
}

fn log_entry_values() -> Vec<(&'static str, LogEntryValue)> {
    let requests = |writes: Vec<WriteRequest>| LogEntryValue {
        value: Some(log_entry_value::Value::Requests(WriteRequests {
            writes,
            ..Default::default()
        })),
        ..Default::default()
    };
    let control = |request: control_request::Value| LogEntryValue {
        value: Some(log_entry_value::Value::ControlRequest(ControlRequest {
            value: Some(request),
            ..Default::default()
        })),
        ..Default::default()
    };
    let write = WriteRequest {
        shard: Some(0),
        puts: vec![
            PutRequest {
                key: b"a".to_vec(),
                value: b"1".to_vec(),
                expected_version_id: Some(-1),
                session_id: Some(5),
                client_identity: Some(b"client-1".to_vec()),
                partition_key: Some(b"p".to_vec()),
                sequence_key_delta: vec![1, 2, u64::MAX],
                secondary_indexes: secondary_indexes(),
                override_version_id: Some(0),
                override_modifications_count: Some(0),
                ..Default::default()
            },
            PutRequest {
                key: b"\xff\xfe".to_vec(),
                op_index: 3,
                ..Default::default()
            },
        ],
        deletes: vec![DeleteRequest {
            key: b"b".to_vec(),
            expected_version_id: Some(0),
            partition_key: Some(Vec::new()),
            op_index: 1,
            ..Default::default()
        }],
        delete_ranges: vec![DeleteRangeRequest {
            start_inclusive: b"c".to_vec(),
            end_exclusive: vec![0xff],
            op_index: 2,
            ..Default::default()
        }],
        ..Default::default()
    };
    vec![
        ("empty", LogEntryValue::default()),
        ("requests", requests(vec![write, WriteRequest::default()])),
        ("requests-empty", requests(Vec::new())),
        (
            "feature-enable",
            control(control_request::Value::FeatureEnable(
                FeatureEnableRequest {
                    features: vec![
                        Feature::FEATURE_DB_CHECKSUM.into(),
                        Feature::FEATURE_RANGE_END_INCLUSIVE.into(),
                    ],
                    ..Default::default()
                },
            )),
        ),
        (
            "record-checksum",
            control(control_request::Value::RecordChecksum(
                RecordChecksumRequest::default(),
            )),
        ),
        (
            "split-filter",
            control(control_request::Value::SplitFilter(SplitFilterRequest {
                max_records: 100,
                ..Default::default()
            })),
        ),
    ]
}
