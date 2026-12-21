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

//! The checks of each subscription, and of the redeliveries.

use std::collections::{BTreeMap, BTreeSet};

use crate::checkers::history::{
    History, NotificationBatch, NotificationKind, Operation, Outcome, Request, Response, ShardId,
    Subscription, SubscriptionId,
};
use crate::checkers::key_order;
use crate::checkers::timeline::{SessionEnds, Timelines};
use crate::checkers::violation::{Checker, Violation};

/// Checks the notification streams.
#[must_use]
pub fn check(history: &History) -> Vec<Violation> {
    let known = KnownVersions::new(history);
    let timelines = Timelines::new(history, SessionEnds::Anytime);
    let mut violations = Vec::new();
    for subscription in &history.subscriptions {
        let batches: Vec<&NotificationBatch> = history
            .notifications
            .iter()
            .filter(|batch| batch.subscription == subscription.id)
            .collect();
        check_subscription(
            history,
            &known,
            &timelines,
            subscription,
            &batches,
            &mut violations,
        );
    }
    check_redeliveries(history, &mut violations);
    super::completeness::check(history, &mut violations);
    violations
}

fn check_subscription(
    history: &History,
    known: &KnownVersions<'_>,
    timelines: &Timelines<'_>,
    subscription: &Subscription,
    batches: &[&NotificationBatch],
    violations: &mut Vec<Violation>,
) {
    let violation = |key: Option<&str>, message: String| Violation {
        checker: Checker::Notifications,
        key: key.map(str::to_owned),
        operations: Vec::new(),
        message: format!("subscription {}: {message}", subscription.id.0),
    };
    let mut last_offset = subscription.start_offset.map(|offset| offset - 1);
    let mut last_versions: BTreeMap<&str, i64> = BTreeMap::new();
    for batch in batches {
        if last_offset.is_some_and(|last| batch.offset <= last) {
            violations.push(violation(
                None,
                format!(
                    "offset {} after offset {}",
                    batch.offset,
                    last_offset.unwrap_or_default()
                ),
            ));
        }
        last_offset = Some(batch.offset);
        let mut keys = BTreeSet::new();
        for notification in &batch.notifications {
            let key = notification.key.as_str();
            if !keys.insert(key) {
                violations.push(violation(
                    Some(key),
                    format!("batch {} names the key twice", batch.offset),
                ));
            }
            let written = match &notification.kind {
                NotificationKind::RangeDeleted { end } => range_deleted(history, key, end, batch),
                NotificationKind::Deleted => {
                    timelines.is_sequence_key(key) || deleted(history, key, batch)
                }
                _ => timelines.is_sequence_key(key) || put(history, key, batch),
            };
            if !written {
                violations.push(violation(
                    Some(key),
                    format!(
                        "batch {} has {:?}, which no write sent before it explains",
                        batch.offset, notification.kind
                    ),
                ));
            }
            let (NotificationKind::Created { version_id }
            | NotificationKind::Modified { version_id }) = notification.kind
            else {
                continue;
            };
            if let Some(&last) = last_versions.get(key)
                && version_id <= last
            {
                violations.push(violation(
                    Some(key),
                    format!("version {version_id} notified after version {last}"),
                ));
            }
            last_versions.insert(key, version_id);
            let created = matches!(notification.kind, NotificationKind::Created { .. });
            if let Some(modifications) = known.modifications(key, version_id)
                && created != (modifications == 0)
            {
                violations.push(violation(
                    Some(key),
                    format!(
                        "{:?} for a version with modifications_count {modifications}",
                        notification.kind
                    ),
                ));
            }
            if let Some(other) = known.owner(subscription.shard, version_id)
                && other != key
            {
                violations.push(violation(
                    Some(key),
                    format!("version {version_id} is the version of {other:?}"),
                ));
            }
        }
    }
}

fn check_redeliveries(history: &History, violations: &mut Vec<Violation>) {
    let shards: BTreeMap<SubscriptionId, ShardId> = history
        .subscriptions
        .iter()
        .map(|subscription| (subscription.id, subscription.shard))
        .collect();
    let mut delivered: BTreeMap<(ShardId, i64), &NotificationBatch> = BTreeMap::new();
    for batch in &history.notifications {
        let Some(&shard) = shards.get(&batch.subscription) else {
            continue;
        };
        let Some(earlier) = delivered.insert((shard, batch.offset), batch) else {
            continue;
        };
        let mut left = earlier.notifications.clone();
        let mut right = batch.notifications.clone();
        left.sort_by(|a, b| a.key.cmp(&b.key));
        right.sort_by(|a, b| a.key.cmp(&b.key));
        if left != right {
            violations.push(Violation {
                checker: Checker::Notifications,
                key: None,
                operations: Vec::new(),
                message: format!(
                    "shard {} delivered two different batches at offset {}",
                    shard.0, batch.offset
                ),
            });
        }
    }
}

/// Whether a put of `key`, not refused, was sent before `batch` arrived.
fn put(history: &History, key: &str, batch: &NotificationBatch) -> bool {
    sent_before(history, batch).any(|operation| match &operation.request {
        Request::Put(put) => put.key == key,
        _ => false,
    })
}

/// Whether a delete of `key`, or an ephemeral put of it, not refused, was
/// sent before `batch` arrived.
fn deleted(history: &History, key: &str, batch: &NotificationBatch) -> bool {
    sent_before(history, batch).any(|operation| match &operation.request {
        Request::Delete { key: deleted, .. } => deleted == key,
        Request::Put(put) => put.key == key && put.session.is_some(),
        _ => false,
    })
}

/// Whether a delete-range of `[min, max)`, not refused, was sent before
/// `batch` arrived.
fn range_deleted(history: &History, min: &str, max: &str, batch: &NotificationBatch) -> bool {
    sent_before(history, batch).any(|operation| {
        matches!(&operation.request, Request::DeleteRange { min: start, max: end } if start == min && end == max)
    })
}

fn sent_before<'a>(
    history: &'a History,
    batch: &'a NotificationBatch,
) -> impl Iterator<Item = &'a Operation> {
    history.operations.iter().filter(move |operation| {
        operation.invoked < batch.received && !matches!(operation.outcome, Outcome::Refused(_))
    })
}

/// Whether a notification of `key` covers it: one of the key, or a range
/// notification whose range holds it.
pub(super) fn touches(key: &str, notification_key: &str, kind: &NotificationKind) -> bool {
    match kind {
        NotificationKind::RangeDeleted { end } => {
            notification_key == key || key_order::in_range(key, notification_key, end)
        }
        _ => notification_key == key,
    }
}

/// The versions that acknowledged puts and reads showed.
#[derive(Debug)]
pub(super) struct KnownVersions<'a> {
    /// `modifications_count` by key and version id.
    by_key: BTreeMap<(&'a str, i64), i64>,
    /// The key of a version id, by shard, as the acknowledged puts made them.
    by_shard: BTreeMap<(ShardId, i64), &'a str>,
}

impl<'a> KnownVersions<'a> {
    fn new(history: &'a History) -> Self {
        let mut by_key = BTreeMap::new();
        let mut by_shard = BTreeMap::new();
        for operation in &history.operations {
            match &operation.outcome {
                Outcome::Acked(Response::Put { key, version }) => {
                    by_key.insert(
                        (key.as_str(), version.version_id),
                        version.modifications_count,
                    );
                    if let Some(shard) = operation.shard {
                        by_shard.insert((shard, version.version_id), key.as_str());
                    }
                }
                Outcome::Acked(Response::Record(record)) => {
                    by_key.insert(
                        (record.key.as_str(), record.version.version_id),
                        record.version.modifications_count,
                    );
                }
                Outcome::Acked(Response::Records(records)) => {
                    for record in records {
                        by_key.insert(
                            (record.key.as_str(), record.version.version_id),
                            record.version.modifications_count,
                        );
                    }
                }
                _ => {}
            }
        }
        KnownVersions { by_key, by_shard }
    }

    fn modifications(&self, key: &str, version_id: i64) -> Option<i64> {
        self.by_key.get(&(key, version_id)).copied()
    }

    fn owner(&self, shard: ShardId, version_id: i64) -> Option<&'a str> {
        self.by_shard.get(&(shard, version_id)).copied()
    }
}

#[cfg(test)]
mod tests;
