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

//! That every acknowledged write is notified, on the shards whose streams
//! covered it.

use std::collections::BTreeMap;

use super::notifications::touches;
use crate::checkers::history::{
    History, NotificationBatch, NotificationKind, Operation, Outcome, Request, Response, ShardId,
    Time,
};
use crate::checkers::violation::{Checker, Violation};

/// Checks that every acknowledged write of a covered shard is notified.
pub(super) fn check(history: &History, violations: &mut Vec<Violation>) {
    let covered = covered_shards(history);
    for operation in &history.operations {
        let Outcome::Acked(response) = &operation.outcome else {
            continue;
        };
        let shards: Vec<ShardId> = covered
            .iter()
            .filter(|(shard, started)| {
                operation.shard.is_none_or(|own| own == **shard) && **started <= operation.invoked
            })
            .map(|(shard, _)| *shard)
            .collect();
        if shards.is_empty() || (operation.shard.is_none() && shards.len() != covered.len()) {
            continue;
        }
        let batches = |shard: ShardId| batches_of(history, shard);
        let (key, missing) = match (&operation.request, response) {
            (Request::Put(_), Response::Put { key, version }) => (
                key.as_str(),
                format!("the put of version {} is not notified", version.version_id),
            ),
            (Request::Delete { key, .. }, _) => {
                (key.as_str(), "the delete is not notified".to_owned())
            }
            (Request::DeleteRange { min, max }, _) => (
                min.as_str(),
                format!("the delete of [{min:?}, {max:?}) is not notified"),
            ),
            _ => continue,
        };
        let notified = |shard: ShardId| match (&operation.request, response) {
            (Request::Put(_), Response::Put { version, .. }) => {
                put_notified(&batches(shard), key, version.version_id)
            }
            (Request::Delete { .. }, _) => {
                let before = acked_before(history, key, operation.invoked);
                delete_notified(&batches(shard), key, before)
            }
            _ => batches(shard).iter().any(|batch| {
                batch
                    .notifications
                    .iter()
                    .any(|notification| notification.key == key)
            }),
        };
        // A delete-range goes to every shard; a put or a delete to one
        let is_range = matches!(operation.request, Request::DeleteRange { .. });
        let complete = if is_range && operation.shard.is_none() {
            shards.iter().all(|&shard| notified(shard))
        } else {
            shards.iter().any(|&shard| notified(shard))
        };
        if !complete {
            violations.push(Violation {
                checker: Checker::Notifications,
                key: Some(key.to_owned()),
                operations: vec![operation.id],
                message: missing,
            });
        }
    }
}

/// The shards with a subscription open at the end, with when their first
/// subscription began.
fn covered_shards(history: &History) -> BTreeMap<ShardId, Time> {
    let mut first: BTreeMap<ShardId, Time> = BTreeMap::new();
    for subscription in &history.subscriptions {
        let started = first
            .entry(subscription.shard)
            .or_insert(subscription.started);
        *started = (*started).min(subscription.started);
    }
    first
        .into_iter()
        .filter(|(shard, _)| {
            history
                .subscriptions
                .iter()
                .any(|subscription| subscription.shard == *shard && subscription.ended.is_none())
        })
        .collect()
}

/// The batches that the subscriptions of `shard` delivered.
fn batches_of(history: &History, shard: ShardId) -> Vec<&NotificationBatch> {
    history
        .notifications
        .iter()
        .filter(|batch| {
            history.subscriptions.iter().any(|subscription| {
                subscription.id == batch.subscription && subscription.shard == shard
            })
        })
        .collect()
}

/// The highest version of `key` that a put acknowledged before `time`.
fn acked_before(history: &History, key: &str, time: Time) -> Option<i64> {
    history
        .operations
        .iter()
        .filter(|operation| {
            operation
                .completed
                .is_some_and(|completed| completed < time)
        })
        .filter_map(|operation: &Operation| match &operation.outcome {
            Outcome::Acked(Response::Put { key: put, version }) if put == key => {
                Some(version.version_id)
            }
            _ => None,
        })
        .max()
}

/// The highest offset that notified a put of `key` at a version in `range`.
fn last_offset_of_versions(
    batches: &[&NotificationBatch],
    key: &str,
    included: impl Fn(i64) -> bool,
) -> Option<i64> {
    batches
        .iter()
        .filter(|batch| {
            batch.notifications.iter().any(|notification| {
                notification.key == key
                    && matches!(notification.kind,
                        NotificationKind::Created { version_id } | NotificationKind::Modified { version_id }
                            if included(version_id))
            })
        })
        .map(|batch| batch.offset)
        .max()
}

/// Whether the put of `key` at `version_id` is notified: at its version or a
/// later one, or by a deletion after the notifications of its earlier
/// versions, which coalesced it in its batch.
fn put_notified(batches: &[&NotificationBatch], key: &str, version_id: i64) -> bool {
    let earlier = last_offset_of_versions(batches, key, |notified| notified < version_id);
    batches
        .iter()
        .filter(|batch| earlier.is_none_or(|earlier| batch.offset > earlier))
        .flat_map(|batch| &batch.notifications)
        .any(|notification| match &notification.kind {
            NotificationKind::Created {
                version_id: notified,
            }
            | NotificationKind::Modified {
                version_id: notified,
            } => notification.key == key && *notified >= version_id,
            kind => touches(key, &notification.key, kind),
        })
}

/// Whether a delete of `key`, after the puts acknowledged up to version
/// `before`, is notified: by any notification of the key after theirs.
fn delete_notified(batches: &[&NotificationBatch], key: &str, before: Option<i64>) -> bool {
    let earlier = before
        .and_then(|before| last_offset_of_versions(batches, key, |notified| notified <= before));
    batches
        .iter()
        .filter(|batch| earlier.is_none_or(|earlier| batch.offset > earlier))
        .flat_map(|batch| &batch.notifications)
        .any(|notification| touches(key, &notification.key, &notification.kind))
}
