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

//! One call of a client: what it asked, when, and what it learned.

use std::time::Duration;

use super::time::Time;

/// The id of an operation, unique in a history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OperationId(pub u64);

/// The id of a client of the scenario.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(pub u32);

/// The id of a shard, as the coordinator numbers them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardId(pub i64);

/// The id of a session, as the shard that created it returned it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SessionId(pub i64);

/// One call of a client, from its invoke to its completion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Operation {
    /// Unique in the history.
    pub id: OperationId,
    /// The client that made the call.
    pub client: ClientId,
    /// The shard that the call went to, when the client knows it.
    pub shard: Option<ShardId>,
    /// When the client sent the call.
    pub invoked: Time,
    /// When the client learned its outcome; `None` if it never did, as when
    /// the client died first. Such an operation is [`Outcome::Unknown`].
    pub completed: Option<Time>,
    /// What the call asked.
    pub request: Request,
    /// What the client learned of it.
    pub outcome: Outcome,
}

/// What a call asked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// A put of a record, or of a new key in a sequence.
    Put(Put),
    /// A delete of one record.
    Delete {
        /// The key of the record.
        key: String,
        /// The version that the record must have.
        expected: Expected,
    },
    /// A delete of the records whose keys are in `[min, max)`, in Oxia's
    /// order of keys.
    DeleteRange {
        /// The first key of the range.
        min: String,
        /// The end of the range, excluded.
        max: String,
    },
    /// A read of one record.
    Get(Get),
    /// A list of the keys in `[min, max)`: of records, or of the secondary
    /// keys of `index`.
    List(Scan),
    /// A scan of the records in `[min, max)`, or of those whose secondary key
    /// in `index` is in it.
    RangeScan(Scan),
    /// A new session of the client, on the operation's shard.
    CreateSession {
        /// After how long without a keep-alive the shard expires it.
        timeout: Duration,
    },
    /// A keep-alive of a session.
    KeepAlive {
        /// The session.
        session: SessionId,
    },
    /// The close of a session, which deletes its records.
    CloseSession {
        /// The session.
        session: SessionId,
    },
}

/// A put.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Put {
    /// The key; the prefix of the new key with `sequence_deltas`.
    pub key: String,
    /// Unique among the puts of the key (of the prefix, in a sequence), so a
    /// read tells which put it sees.
    pub value: Vec<u8>,
    /// The version that the record must have.
    pub expected: Expected,
    /// The session that owns the record, for an ephemeral one.
    pub session: Option<SessionId>,
    /// The key that routes the record to its shard, instead of `key`.
    pub partition_key: Option<String>,
    /// For a put in a sequence, what it adds to each part of the last key.
    pub sequence_deltas: Vec<u64>,
    /// The entries that the record gives the secondary indexes.
    pub secondary_indexes: Vec<SecondaryIndex>,
}

/// An entry that a record gives a secondary index.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SecondaryIndex {
    /// The name of the index.
    pub index: String,
    /// The secondary key of the record in it.
    pub key: String,
}

/// The version that a conditional write needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expected {
    /// Any, or none: not conditional.
    Any,
    /// No record.
    NotExists,
    /// The record at this version id.
    Version(i64),
}

/// A read of one record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Get {
    /// The key, or the secondary key with `index`.
    pub key: String,
    /// Which record the read returns, relative to `key`.
    pub comparison: Comparison,
    /// The secondary index that `key` is a key of.
    pub index: Option<String>,
    /// The key that routes the read to its shard, instead of `key`.
    pub partition_key: Option<String>,
}

/// Which record a [`Get`] returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Comparison {
    /// The record at the key.
    Equal,
    /// The highest key at or below.
    Floor,
    /// The lowest key at or above.
    Ceiling,
    /// The highest key below.
    Lower,
    /// The lowest key above.
    Higher,
}

/// A list or a range scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scan {
    /// The first key of the range.
    pub min: String,
    /// The end of the range, excluded.
    pub max: String,
    /// The secondary index whose keys the range is of.
    pub index: Option<String>,
    /// The key that routes the call to one shard, instead of all.
    pub partition_key: Option<String>,
}

/// What the client learned of a call. As the put-only `History` of the
/// gRPC-fault scenarios (#2215), for every kind of operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The server answered with success.
    Acked(Response),
    /// The server answered with a status that says it didn't apply the call.
    Refused(Refusal),
    /// The call failed, or never completed: the server may have applied it,
    /// at any time after its invoke, even after a later call of the client.
    Unknown,
}

/// The answer of a call that succeeded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Response {
    /// A put: the key it wrote, which a sequence assigns, and the version.
    Put {
        /// The key of the record.
        key: String,
        /// The version of the record that the put made.
        version: Version,
    },
    /// A get that found a record.
    Record(Record),
    /// A list: the keys, in the order the client returned them.
    Keys(Vec<String>),
    /// A range scan: the records, in the order the client returned them.
    Records(Vec<Record>),
    /// A new session.
    Session(SessionId),
    /// A delete, a delete-range, a keep-alive or a close.
    Done,
}

/// Why a server refused a call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// No record: a get or a delete found nothing.
    KeyNotFound,
    /// The record isn't at the expected version, or exists when it mustn't.
    UnexpectedVersionId,
    /// The session doesn't exist: never made, closed or expired.
    SessionDoesNotExist,
    /// Another status that says the call wasn't applied.
    Other(String),
}

/// A record as a read returned it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    /// The key of the record.
    pub key: String,
    /// Its value.
    pub value: Vec<u8>,
    /// Its version.
    pub version: Version,
}

/// The version of a record.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Version {
    /// The shard's id of the write that made it.
    pub version_id: i64,
    /// How many puts modified the record since it was created.
    pub modifications_count: i64,
    /// When the record was created, in the server's milliseconds.
    pub created_timestamp: u64,
    /// When the record was last put, in the server's milliseconds.
    pub modified_timestamp: u64,
    /// The session that owns an ephemeral record.
    pub session_id: Option<SessionId>,
    /// The identity of the client that owns an ephemeral record.
    pub client_identity: Option<String>,
}
