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
use std::io::Write as _;

use buffa::{EnumValue, MessageField, MessageView, SizeCache, ViewEncode};
use oxia_common::feature::{self, Features};
use oxia_proto::io::oxia::proto::v1::{GetResponse, Status};
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::Feature;
use roble::Fs;

use super::db::{FEATURE_FLAG_PREFIX, INVALID_OFFSET};
use super::error::{DbError, Rejection};
use crate::db::kvstore::{Comparison, GetBuf, IteratorOpts, Kv, SnapshotReader, WriteBatch};
use crate::db::notifications::NOTIFICATIONS_PREFIX;
use crate::db::{SplitFilter, split_filter};

/// Writes to `response` that a read found the record whose entry is `entry`:
/// the version of the entry, its value if `include_value`, and the `key` and
/// the `secondary_key` that the response returns, if any. An empty value is
/// left out, as Go leaves it: its stored entry doesn't encode it, and reads
/// back as none.
pub(in crate::db) fn set_found(
    response: &mut GetResponse,
    key: Option<&[u8]>,
    secondary_key: Option<&[u8]>,
    entry: &StorageEntryView<'_>,
    include_value: bool,
) {
    response.status = Status::OK.into();
    let version = response.version.get_or_insert_default();
    version.version_id = entry.version_id;
    version.modifications_count = entry.modifications_count;
    version.created_timestamp = entry.creation_timestamp;
    version.modified_timestamp = entry.modification_timestamp;
    version.session_id = entry.session_id;
    set_bytes(&mut version.client_identity, entry.client_identity);
    let value = include_value.then_some(entry.value);
    set_bytes(&mut response.value, value.filter(|value| !value.is_empty()));
    set_bytes(&mut response.key, key);
    set_bytes(&mut response.secondary_index_key, secondary_key);
}

/// Writes to `response` that a read found no record, with the `key` and the
/// `secondary_key` that the response returns all the same, if any.
pub(crate) fn set_not_found(
    response: &mut GetResponse,
    key: Option<&[u8]>,
    secondary_key: Option<&[u8]>,
) {
    response.status = Status::KEY_NOT_FOUND.into();
    response.version = MessageField::none();
    response.value = None;
    set_bytes(&mut response.key, key);
    set_bytes(&mut response.secondary_index_key, secondary_key);
}

/// Sets `field` to a copy of `value`, in the room that it has.
pub(super) fn set_bytes(field: &mut Option<Vec<u8>>, value: Option<&[u8]>) {
    match value {
        Some(value) => {
            let field = field.get_or_insert_default();
            field.clear();
            field.extend_from_slice(value);
        }
        None => *field = None,
    }
}

/// Puts `entry` in `key`, encoded into the batch.
pub(super) fn put_entry<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    sizes: &mut SizeCache,
    key: &[u8],
    entry: &StorageEntryView<'_>,
) -> Result<(), DbError> {
    sizes.clear();
    let len = entry.compute_size(sizes) as usize;
    batch.put_with(key, len, |mut buf| entry.write_to(sizes, &mut buf))
}

/// Puts in `key` the record of `value`, as the database records its own: with
/// the version id of no put, and created at `timestamp`.
pub(in crate::db) fn put_internal<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    sizes: &mut SizeCache,
    key: &[u8],
    value: &[u8],
    timestamp: u64,
) -> Result<(), DbError> {
    let entry = StorageEntryView {
        value,
        version_id: INVALID_OFFSET,
        creation_timestamp: timestamp,
        modification_timestamp: timestamp,
        ..Default::default()
    };
    put_entry(batch, sizes, key, &entry)
}

/// Puts in `key` the record of `number`, in ASCII, as the database records its
/// own numbers.
pub(in crate::db) fn put_number<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    sizes: &mut SizeCache,
    key: &[u8],
    number: i64,
    timestamp: u64,
) -> Result<(), DbError> {
    // The longest is i64::MIN, of 20 bytes
    let mut ascii = [0; 20];
    let mut rest = &mut ascii[..];
    write!(rest, "{number}").expect("20 bytes take any i64");
    let len = 20 - rest.len();
    put_internal(batch, sizes, key, &ascii[..len], timestamp)
}

/// What a number is read from, as Go's `pointReader`: the store of a shard,
/// or the files of a checkpoint.
pub(in crate::db) trait PointReader {
    /// Reads the value of `key` into `buf`, and returns whether there is one.
    async fn get_equal(&self, key: &[u8], buf: &mut GetBuf) -> Result<bool, DbError>;
}

impl<F: Fs> PointReader for Kv<F> {
    async fn get_equal(&self, key: &[u8], buf: &mut GetBuf) -> Result<bool, DbError> {
        self.get(key, Comparison::Equal, IteratorOpts::NO_INTERNAL_KEYS, buf)
            .await
    }
}

impl<F: Fs> PointReader for SnapshotReader<F> {
    async fn get_equal(&self, key: &[u8], buf: &mut GetBuf) -> Result<bool, DbError> {
        self.get(key, Comparison::Equal, buf).await
    }
}

/// The number that the database recorded in `key`, in ASCII, or `None` if it
/// recorded none. Go reads it with `Sscanf`, which also takes the spaces
/// before it and ignores what follows it, neither of which the database
/// writes.
pub(in crate::db) async fn read_number(
    kv: &impl PointReader,
    key: &'static [u8],
    buf: &mut GetBuf,
) -> Result<Option<i64>, DbError> {
    if !kv.get_equal(key, buf).await? {
        return Ok(None);
    }
    let entry = decode_entry(key, buf.value())?;
    let number = std::str::from_utf8(entry.value)
        .ok()
        .and_then(|number| number.parse().ok());
    number.map(Some).ok_or(DbError::InvalidNumber { key })
}

/// The filter of a split child that the database recorded, if any.
pub(super) async fn read_split_filter<F: Fs>(
    kv: &Kv<F>,
    buf: &mut GetBuf,
) -> Result<Option<SplitFilter>, DbError> {
    if !kv.get_equal(split_filter::SPLIT_FILTER_KEY, buf).await? {
        return Ok(None);
    }
    let entry = decode_entry(split_filter::SPLIT_FILTER_KEY, buf.value())?;
    serde_json::from_slice(entry.value)
        .map(Some)
        .map_err(DbError::InvalidSplitFilter)
}

/// The features that the database records as enabled.
///
/// Fails on a feature that this binary doesn't support, whether it is a binary
/// rolled back over a database that enabled a newer feature, or the database
/// came from a snapshot: applying the entries with the feature off would
/// silently diverge from the replicas that have it.
pub(super) async fn read_features<F: Fs>(kv: &Kv<F>) -> Result<Features, DbError> {
    let mut features = Features::NONE;
    // A prefix break rather than an upper bound: the bound that is safe
    // differs between the key encodings
    let mut it = kv
        .range_scan(FEATURE_FLAG_PREFIX, b"", IteratorOpts::SHOW_INTERNAL_KEYS)
        .await?;
    while it.is_valid() {
        let Some(digits) = it.key().strip_prefix(FEATURE_FLAG_PREFIX) else {
            break;
        };
        let feature = feature_of_flag(digits).ok_or_else(|| DbError::InvalidFeatureFlagKey {
            key: it.key().to_vec(),
        })?;
        let Some(supported) = feature::supported(feature) else {
            return Err(DbError::UnsupportedFeatures(vec![feature]));
        };
        features.insert(supported);
        it.next().await?;
    }
    Ok(features)
}

/// Writes into `key` the key of the flag of the feature `number`, which isn't
/// negative.
pub(super) fn feature_flag_key(number: i32, key: &mut Vec<u8>) {
    key.clear();
    key.extend_from_slice(FEATURE_FLAG_PREFIX);
    write!(key, "{number:010}").expect("a Vec takes every write");
}

pub(super) fn add_one(counter: &Cell<u64>) {
    counter.set(counter.get() + 1);
}

/// Appends `value` to `out` as Go's `%016x` formats it, in the keys of the
/// notification batches and of the sessions: 16 hexadecimal digits, or, for a
/// negative value, a sign and 15 digits of its magnitude, at least.
pub(crate) fn push_hex16(value: i64, out: &mut Vec<u8>) {
    let written = if value < 0 {
        write!(out, "-{:015x}", value.unsigned_abs())
    } else {
        write!(out, "{value:016x}")
    };
    written.expect("a Vec takes every write");
}

/// The feature whose flag key ends with `digits`, its number in 10 digits as
/// [`feature_flag_key`] writes it, or `None` if it ends otherwise.
fn feature_of_flag(digits: &[u8]) -> Option<EnumValue<Feature>> {
    if digits.len() != 10 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    // Ten digits fit in an i64, and not always in an i32
    let number = digits
        .iter()
        .fold(0_i64, |number, digit| number * 10 + i64::from(digit - b'0'));
    i32::try_from(number).ok().map(EnumValue::from)
}

/// The entry of the record at `key`, which `value` holds.
pub(crate) fn decode_entry<'a>(
    key: &[u8],
    value: &'a [u8],
) -> Result<StorageEntryView<'a>, DbError> {
    StorageEntryView::decode_view(value).map_err(|source| DbError::CorruptedRecord {
        key: key.to_vec(),
        source,
    })
}

/// The entry of the record at `key` that a write reads. A notification batch
/// is not an entry: a write that reads one as a record is rejected, rather
/// than the record found damaged.
pub(crate) fn decode_record<'a>(
    key: &[u8],
    value: &'a [u8],
) -> Result<StorageEntryView<'a>, DbError> {
    decode_entry(key, value).map_err(|e| match e {
        DbError::CorruptedRecord { key, .. } if key.starts_with(NOTIFICATIONS_PREFIX) => {
            DbError::WriteRejected(Rejection::InvalidSystemRecord { key })
        }
        e => e,
    })
}
