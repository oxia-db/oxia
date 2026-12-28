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

//! The notification batches that a split child inherits from its parent, from
//! `split_notifications.go`: of those, the child delivers the notifications
//! whose key hash is on its side of the split, so that a subscriber that
//! resumes on both children, from the last offset it read from their parent,
//! gets each of them once.

use buffa::Message;
use oxia_ds_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::HashRange;
use roble::Fs;
use serde::{Deserialize, Serialize};

use crate::DbError;
use crate::db::put_internal;
use crate::kvstore::WriteBatch;
use crate::notifications::{NotificationBatches, decode_notification_batch};

pub(crate) const INHERITED_NOTIFICATIONS_KEY: &[u8] = b"__oxia/split-notifications";

/// The `last_offset` of the batches that a split child inherits at a split,
/// until it writes a batch of its own: every batch it holds until then is
/// inherited.
pub(crate) const INHERITED_NOTIFICATIONS_OPEN: i64 = i64::MAX;

/// The notification batches that a split child copied from its parent, which
/// the other child copied as well, as Go's `inheritedNotifications`: one entry
/// per split that the child descends from, in their order. A batch was
/// inherited at the first split whose `last_offset` is not below its offset,
/// and the range of that split, which each later split narrowed, holds the
/// notifications that the child delivers of it. The batches of the child's own
/// writes follow the last split: it delivers them all. It is recorded in JSON,
/// with Go's field names.
pub(crate) type InheritedNotifications = Vec<InheritedNotificationsSplit>;

/// The batches that a split child inherited at a split.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub(crate) struct InheritedNotificationsSplit {
    /// The offset of the last batch that the child inherited at the split, or
    /// [`INHERITED_NOTIFICATIONS_OPEN`].
    pub last_offset: i64,
    /// The range of the key hashes of the notifications that the child
    /// delivers, of the batches it inherited at the split.
    pub min_hash: u32,
    /// The upper bound of that range, as `min_hash` is its lower bound.
    pub max_hash: u32,
}

/// The range of the key hashes of the notifications that a split child, of
/// `child_range`, delivers of the batches it inherits from its parent, of
/// `parent_range`, as Go's `splitNotificationsRange`: its own range, extended
/// to the bound of the hash space on each side where it reaches the bound of
/// the range of the parent. A notification of a record that its partition key
/// placed in the parent can have a key hash outside the range of the parent: it
/// goes to the child on that side.
///
/// Without the range of the parent, a child that reaches a bound of the hash
/// space knows that it is on that side of the split, and delivers its own
/// range. Any other child delivers all the notifications: the subscriber gets
/// those of its range twice, rather than miss the others.
pub(crate) fn split_notifications_range(
    child_range: &HashRange,
    parent_range: Option<&HashRange>,
) -> (u32, u32) {
    let (mut min_hash, mut max_hash) = (child_range.min, child_range.max);
    let Some(parent_range) = parent_range else {
        if min_hash == 0 || max_hash == u32::MAX {
            return (min_hash, max_hash);
        }
        return (0, u32::MAX);
    };
    if min_hash == parent_range.min {
        min_hash = 0;
    }
    if max_hash == parent_range.max {
        max_hash = u32::MAX;
    }
    (min_hash, max_hash)
}

/// The inherited notifications of a child of a shard that has inherited `in_`,
/// at a new split whose range of the delivered notifications is `[min_hash,
/// max_hash]`, as Go's `withSplit`: of the batches that its parent inherited,
/// those in the range of the parent that are in this range too, and of the
/// batches of the parent, those in this range, up to the batch it writes first.
pub(crate) fn with_split(
    in_: &[InheritedNotificationsSplit],
    min_hash: u32,
    max_hash: u32,
) -> InheritedNotifications {
    let mut res: InheritedNotifications = in_
        .iter()
        .map(|split| InheritedNotificationsSplit {
            last_offset: split.last_offset,
            min_hash: split.min_hash.max(min_hash),
            max_hash: split.max_hash.min(max_hash),
        })
        .collect();
    res.push(InheritedNotificationsSplit {
        last_offset: INHERITED_NOTIFICATIONS_OPEN,
        min_hash,
        max_hash,
    });
    res
}

/// Whether the child hasn't written a batch of its own since its last split,
/// as Go's `open`.
pub(crate) fn is_open(in_: &[InheritedNotificationsSplit]) -> bool {
    in_.last()
        .is_some_and(|split| split.last_offset == INHERITED_NOTIFICATIONS_OPEN)
}

/// The inherited notifications of a child whose batches of the last split end
/// at `last_offset`, as Go's `closedAt`.
pub(crate) fn closed_at(
    in_: &[InheritedNotificationsSplit],
    last_offset: i64,
) -> InheritedNotifications {
    let mut res = in_.to_vec();
    if let Some(last) = res.last_mut() {
        last.last_offset = last_offset;
    }
    res
}

/// Keeps in `batches` the notifications that the child delivers, as Go's
/// `filter`: it filters the batches it inherited. A batch left without
/// notifications stays, so that the subscriber moves past its offset.
pub(crate) fn filter(
    in_: &[InheritedNotificationsSplit],
    batches: &mut NotificationBatches,
) -> Result<(), DbError> {
    let Some(last) = in_.last() else {
        return Ok(());
    };
    match batches.iter().next() {
        Some((offset, _)) if offset <= last.last_offset => {}
        _ => return Ok(()),
    }
    let mut filtered = NotificationBatches::default();
    let mut split = 0;
    for (offset, batch) in batches.iter() {
        while split < in_.len() && in_[split].last_offset < offset {
            split += 1;
        }
        if split == in_.len() {
            filtered.push_encoded(offset, batch)?;
            continue;
        }
        let range = (in_[split].min_hash, in_[split].max_hash);
        filter_notification_batch(offset, batch, range, &mut filtered)?;
    }
    *batches = filtered;
    Ok(())
}

fn filter_notification_batch(
    offset: i64,
    batch: &[u8],
    (min_hash, max_hash): (u32, u32),
    filtered: &mut NotificationBatches,
) -> Result<(), DbError> {
    let mut nb = decode_notification_batch(batch).map_err(DbError::CorruptedNotificationBatch)?;
    let len = nb.notifications.len();
    nb.notifications.retain(|entry| {
        let hash = xxh332(entry.key.as_deref().unwrap_or_default());
        hash >= min_hash && hash <= max_hash
    });
    if nb.notifications.len() == len {
        return filtered.push_encoded(offset, batch);
    }
    filtered.push_encoded(offset, &nb.encode_to_vec())
}

pub(crate) fn put_inherited_notifications<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    in_: &[InheritedNotificationsSplit],
    timestamp: u64,
) -> Result<(), DbError> {
    let value = serde_json::to_vec(in_).expect("integers serialize");
    put_internal(
        batch,
        &mut buffa::SizeCache::new(),
        INHERITED_NOTIFICATIONS_KEY,
        &value,
        timestamp,
    )
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/split/notifications.rs"]
pub mod tests;
