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

//! A builder of histories for the tests of the checkers. Times are in
//! milliseconds since the start of the scenario.

use std::time::Duration;

use crate::checkers::history::{
    Bounds, ClientId, ClusterEvent, Comparison, Expected, Get, History, Notification,
    NotificationBatch, NotificationKind, Operation, OperationId, Outcome, Put, Record, Refusal,
    Request, Response, Scan, SessionId, ShardId, Subscription, SubscriptionId, Time, Version,
};

/// A history under construction.
pub(in crate::checkers) struct Scenario {
    history: History,
}

impl Scenario {
    /// An empty history, quiesced at 1,000 s, with bounds of 1 s.
    pub(in crate::checkers) fn new() -> Self {
        Scenario {
            history: History {
                operations: Vec::new(),
                subscriptions: Vec::new(),
                notifications: Vec::new(),
                sequence_updates: Vec::new(),
                cluster: Vec::new(),
                quiesced: Time::from_secs(1_000),
                bounds: Bounds {
                    message_delay: Duration::from_secs(1),
                    commit: Duration::from_secs(1),
                },
            },
        }
    }

    /// Adds a call of client 1.
    pub(in crate::checkers) fn op(
        &mut self,
        invoked: u64,
        completed: impl Into<Option<u64>>,
        request: Request,
        outcome: Outcome,
    ) -> OperationId {
        self.op_of(ClientId(1), None, invoked, completed, request, outcome)
    }

    /// Adds a call of `client` to `shard`.
    pub(in crate::checkers) fn op_of(
        &mut self,
        client: ClientId,
        shard: Option<ShardId>,
        invoked: u64,
        completed: impl Into<Option<u64>>,
        request: Request,
        outcome: Outcome,
    ) -> OperationId {
        let id = OperationId(self.history.operations.len() as u64 + 1);
        self.history.operations.push(Operation {
            id,
            client,
            shard,
            invoked: Time::from_millis(invoked),
            completed: completed.into().map(Time::from_millis),
            request,
            outcome,
        });
        id
    }

    /// Adds an event of the cluster.
    pub(in crate::checkers) fn event(&mut self, event: ClusterEvent) {
        self.history.cluster.push(event);
    }

    /// Sets when the history quiesced.
    pub(in crate::checkers) fn quiesce(&mut self, at: u64) {
        self.history.quiesced = Time::from_millis(at);
    }

    pub(in crate::checkers) fn history(&self) -> &History {
        &self.history
    }

    pub(in crate::checkers) fn history_mut(&mut self) -> &mut History {
        &mut self.history
    }
}

/// A put of `value` in `key`, not conditional.
pub(in crate::checkers) fn put(key: &str, value: &str) -> Request {
    Request::Put(put_request(key, value))
}

/// The request of a put of `value` in `key`, to change before wrapping.
pub(in crate::checkers) fn put_request(key: &str, value: &str) -> Put {
    Put {
        key: key.to_owned(),
        value: value.as_bytes().to_vec(),
        expected: Expected::Any,
        session: None,
        partition_key: None,
        sequence_deltas: Vec::new(),
        secondary_indexes: Vec::new(),
    }
}

/// A version: created at 1 ms, modified once per modification after.
pub(in crate::checkers) fn version(version_id: i64, modifications_count: i64) -> Version {
    Version {
        version_id,
        modifications_count,
        created_timestamp: 1,
        modified_timestamp: 1 + modifications_count.unsigned_abs(),
        session_id: None,
        client_identity: None,
    }
}

/// An acknowledged put of `key`.
pub(in crate::checkers) fn put_acked(key: &str, version_id: i64, modifications: i64) -> Outcome {
    Outcome::Acked(Response::Put {
        key: key.to_owned(),
        version: version(version_id, modifications),
    })
}

/// A get of `key`.
pub(in crate::checkers) fn get(key: &str) -> Request {
    get_compared(key, Comparison::Equal)
}

/// A get of the record of `key` by `comparison`.
pub(in crate::checkers) fn get_compared(key: &str, comparison: Comparison) -> Request {
    Request::Get(Get {
        key: key.to_owned(),
        comparison,
        index: None,
        partition_key: None,
    })
}

/// A record.
pub(in crate::checkers) fn record(
    key: &str,
    value: &str,
    version_id: i64,
    modifications: i64,
) -> Record {
    Record {
        key: key.to_owned(),
        value: value.as_bytes().to_vec(),
        version: version(version_id, modifications),
    }
}

/// A get that found a record.
pub(in crate::checkers) fn found(
    key: &str,
    value: &str,
    version_id: i64,
    modifications: i64,
) -> Outcome {
    Outcome::Acked(Response::Record(record(
        key,
        value,
        version_id,
        modifications,
    )))
}

/// A get or a delete that found nothing.
pub(in crate::checkers) fn not_found() -> Outcome {
    Outcome::Refused(Refusal::KeyNotFound)
}

/// A refusal for the version.
pub(in crate::checkers) fn unexpected_version() -> Outcome {
    Outcome::Refused(Refusal::UnexpectedVersionId)
}

/// A delete of `key`.
pub(in crate::checkers) fn delete(key: &str) -> Request {
    Request::Delete {
        key: key.to_owned(),
        expected: Expected::Any,
    }
}

/// A delete of the keys in `[min, max)`.
pub(in crate::checkers) fn delete_range(min: &str, max: &str) -> Request {
    Request::DeleteRange {
        min: min.to_owned(),
        max: max.to_owned(),
    }
}

/// A list or range scan of `[min, max)`.
pub(in crate::checkers) fn scan(min: &str, max: &str) -> Scan {
    Scan {
        min: min.to_owned(),
        max: max.to_owned(),
        index: None,
        partition_key: None,
    }
}

/// A call that succeeded with nothing to return.
pub(in crate::checkers) fn done() -> Outcome {
    Outcome::Acked(Response::Done)
}

/// A new session.
pub(in crate::checkers) fn session_created(session: i64) -> Outcome {
    Outcome::Acked(Response::Session(SessionId(session)))
}

impl Scenario {
    /// Adds a subscription of client 1 to `shard`, from the first offset.
    pub(in crate::checkers) fn subscribe(
        &mut self,
        id: u64,
        shard: i64,
        started: u64,
        ended: Option<u64>,
    ) -> SubscriptionId {
        let id = SubscriptionId(id);
        self.history.subscriptions.push(Subscription {
            id,
            client: ClientId(1),
            shard: ShardId(shard),
            start_offset: None,
            started: Time::from_millis(started),
            ended: ended.map(Time::from_millis),
        });
        id
    }

    /// Adds a batch of notifications that `subscription` delivered.
    pub(in crate::checkers) fn batch(
        &mut self,
        subscription: SubscriptionId,
        offset: i64,
        received: u64,
        notifications: Vec<Notification>,
    ) {
        self.history.notifications.push(NotificationBatch {
            subscription,
            offset,
            received: Time::from_millis(received),
            notifications,
        });
    }
}

/// A `KeyCreated` notification.
pub(in crate::checkers) fn created(key: &str, version_id: i64) -> Notification {
    notification(key, NotificationKind::Created { version_id })
}

/// A `KeyModified` notification.
pub(in crate::checkers) fn modified(key: &str, version_id: i64) -> Notification {
    notification(key, NotificationKind::Modified { version_id })
}

/// A `KeyDeleted` notification.
pub(in crate::checkers) fn deleted(key: &str) -> Notification {
    notification(key, NotificationKind::Deleted)
}

/// A `KeyRangeDeleted` notification.
pub(in crate::checkers) fn range_deleted(min: &str, max: &str) -> Notification {
    notification(
        min,
        NotificationKind::RangeDeleted {
            end: max.to_owned(),
        },
    )
}

fn notification(key: &str, kind: NotificationKind) -> Notification {
    Notification {
        key: key.to_owned(),
        kind,
    }
}
