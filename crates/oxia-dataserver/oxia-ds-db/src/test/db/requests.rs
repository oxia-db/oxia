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

//! The requests and the entries of the tests, and what the tests read of their answers.

use oxia_ds_key::url::path_escape;
use oxia_proto::proto::__buffa::oneof::log_entry_value;
use oxia_proto::proto::WriteRequests;
use oxia_proto::replication::LogEntryView;

use super::*;

/// `entry`, as a cursor of the log reads it.
pub fn view(entry: &LogEntry) -> LogEntryView<'_> {
    LogEntryView {
        term: entry.term,
        offset: entry.offset,
        value: &entry.value,
        timestamp: entry.timestamp,
        ..LogEntryView::default()
    }
}

/// The log entry at `offset` of the write `request`, as the leader of the term 1 writes it.
pub fn write_entry(offset: i64, request: WriteRequest) -> LogEntry {
    let requests = WriteRequests {
        writes: vec![request],
        ..Default::default()
    };
    log_entry(offset, requests.into())
}

/// The log entry at `offset` of the control request `request`, as the leader of the term 1
/// writes it.
pub fn control_entry(offset: i64, request: ControlRequest) -> LogEntry {
    log_entry(offset, request.into())
}

fn log_entry(offset: i64, value: Option<log_entry_value::Value>) -> LogEntry {
    let value = LogEntryValue {
        value,
        ..Default::default()
    };
    LogEntry {
        term: 1,
        offset,
        value: value.encode_to_vec(),
        ..Default::default()
    }
}

/// The control request that enables `features`.
pub fn feature_enable(features: &[Feature]) -> ControlRequest {
    let features = features.iter().map(|&feature| feature.into()).collect();
    ControlRequest {
        value: FeatureEnableRequest {
            features,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}

/// The request of the record of `key`, with its value.
pub fn get_value(key: &str) -> GetRequest {
    GetRequest {
        key: key.into(),
        include_value: true,
        ..Default::default()
    }
}

/// The request of the record that `comparison` finds from `key`.
pub fn get_by(key: &str, comparison: KeyComparisonType) -> GetRequest {
    GetRequest {
        key: key.into(),
        comparison_type: comparison.into(),
        ..Default::default()
    }
}

/// The request of a list of the keys from `start` up to `end`.
pub fn list_range(start: &str, end: &str) -> ListRequest {
    ListRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The request of a range scan of the records from `start` up to `end`.
pub fn scan_range(start: &str, end: &str) -> RangeScanRequest {
    RangeScanRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The keys of `records`, as text.
pub fn keys_of(records: &[GetResponse]) -> Vec<String> {
    let keys = records.iter().map(|record| record.key.as_deref().unwrap());
    keys.map(text).collect()
}

/// The value of `record`, as text.
pub fn value_of(record: &GetResponse) -> String {
    text(record.value.as_deref().unwrap())
}

/// The status of each put of `response`, with the version id and the
/// modifications count of the put if it has a version.
pub fn put_results(response: &WriteResponse) -> Vec<(Status, Option<(i64, i64)>)> {
    let result = |put: &PutResponse| {
        let version = put.version.as_option();
        let version = version.map(|version| (version.version_id, version.modifications_count));
        (status(put.status), version)
    };
    response.puts.iter().map(result).collect()
}

/// The status of each put of `response`.
pub fn put_statuses(response: &WriteResponse) -> Vec<Status> {
    response.puts.iter().map(|put| status(put.status)).collect()
}

/// The status of each deletion of `response`.
pub fn delete_statuses(response: &WriteResponse) -> Vec<Status> {
    response
        .deletes
        .iter()
        .map(|delete| status(delete.status))
        .collect()
}

/// The status of each range deletion of `response`.
pub fn delete_range_statuses(response: &WriteResponse) -> Vec<Status> {
    response
        .delete_ranges
        .iter()
        .map(|range| status(range.status))
        .collect()
}

/// `status`, which is a known one.
pub fn status(status: EnumValue<Status>) -> Status {
    status.as_known().unwrap()
}

pub fn puts(puts: Vec<PutRequest>) -> WriteRequest {
    WriteRequest {
        puts,
        ..Default::default()
    }
}

pub fn put(key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> PutRequest {
    PutRequest {
        key: key.as_ref().to_vec(),
        value: value.as_ref().to_vec(),
        ..Default::default()
    }
}

/// A put of the value "0" whose key the sequence of `key` generates, with
/// the partition key "x".
pub fn sequential(key: &str, deltas: &[u64]) -> PutRequest {
    PutRequest {
        partition_key: Some(b"x".to_vec()),
        sequence_key_delta: deltas.to_vec(),
        ..put(key, "0")
    }
}

/// The key of the sequence of `prefix` with `values`.
pub fn seq_key(prefix: &str, values: &[u64]) -> String {
    values.iter().fold(prefix.to_string(), |key, value| {
        format!("{key}-{value:020}")
    })
}

pub fn delete(key: &str) -> DeleteRequest {
    DeleteRequest {
        key: key.into(),
        ..Default::default()
    }
}

pub fn delete_range(start: &str, end: &str) -> DeleteRangeRequest {
    DeleteRangeRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The secondary index `name` of a put, with the key `key`.
pub fn index(name: &str, key: &str) -> SecondaryIndex {
    SecondaryIndex {
        index_name: name.into(),
        secondary_key: key.into(),
        ..Default::default()
    }
}

/// The bytes of a storage entry that holds `value`, as Go's `marshalEntry`.
pub fn entry_of(value: &str) -> Vec<u8> {
    StorageEntry {
        value: value.into(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// The key of the notification batch of the write at `offset`.
pub fn batch_key(offset: i64) -> Vec<u8> {
    let mut key = Vec::new();
    notification_key(offset, &mut key);
    key
}

/// A notification of a batch: its key, type, version id and range end.
type NotificationOf = (String, NotificationType, Option<i64>, Option<String>);

/// The shard, the offset and the time of `batch`, then its notifications.
pub fn summary(batch: &NotificationBatch) -> (i64, i64, u64, Vec<NotificationOf>) {
    let notification = |entry: &NotificationEntry| {
        let key = text(entry.key.as_deref().unwrap_or_default());
        let notification = &entry.value;
        let range_last = notification.key_range_last.as_deref().map(text);
        let kind = notification.r#type.as_known().unwrap();
        (key, kind, notification.version_id, range_last)
    };
    let notifications = batch.notifications.iter().map(notification).collect();
    (batch.shard, batch.offset, batch.timestamp, notifications)
}

/// The offsets of `batches`.
pub fn offsets(batches: &[NotificationBatch]) -> Vec<i64> {
    batches.iter().map(|batch| batch.offset).collect()
}

/// The keys of the notifications of `batch`, as text.
pub fn notification_keys(batch: &NotificationBatch) -> Vec<String> {
    batch
        .notifications
        .iter()
        .map(|entry| text(entry.key.as_deref().unwrap_or_default()))
        .collect()
}

/// The notification of `key` in `batch`.
pub fn find_notification<'a>(batch: &'a NotificationBatch, key: &str) -> Option<&'a Notification> {
    let entry = batch
        .notifications
        .iter()
        .find(|entry| entry.key.as_deref() == Some(key.as_bytes()))?;
    Some(&entry.value)
}

/// A key, or a value, as text: its ASCII, and its other bytes escaped.
pub fn text(bytes: &[u8]) -> String {
    bytes.escape_ascii().to_string()
}

/// The key of the session `id`.
pub fn session_of(id: i64) -> Vec<u8> {
    let mut key = b"__oxia/session/".to_vec();
    if id < 0 {
        key.extend_from_slice(format!("-{:015x}", id.unsigned_abs()).as_bytes());
    } else {
        key.extend_from_slice(format!("{id:016x}").as_bytes());
    }
    key
}

/// The shadow key of the ephemeral record at `key`, of the session `id`.
pub fn shadow_of(id: i64, key: &[u8]) -> Vec<u8> {
    let mut shadow = session_of(id);
    shadow.push(b'/');
    path_escape(key, &mut shadow);
    shadow
}

/// The key of the entry that the index `name`, with the secondary key
/// `secondary_key`, gives the record at `key`.
pub fn index_key_of(key: &[u8], name: &str, secondary_key: &str) -> Vec<u8> {
    let mut entry = format!("__oxia/idx/{name}/{secondary_key}\x01").into_bytes();
    path_escape(key, &mut entry);
    entry
}

/// Ephemeral keys whose escaped form starts with a byte below '/', and above
/// it. With the natural key sorting, the legacy range of the shadow keys of a
/// session only holds the shadow keys of the former.
pub const EPHEMERAL_KEYS_BELOW_SLASH: [&str; 6] =
    ["!bang", "$dollar", "-dash", ".dot", "/x/y", "é"];

pub const EPHEMERAL_KEYS_ABOVE_SLASH: [&str; 8] =
    ["0eph", "9", ":colon", "@at", "A", "_under", "a", "~tilde"];
