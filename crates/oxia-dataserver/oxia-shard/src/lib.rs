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

//! The shards of a data slot, as `oxiad/dataserver` has those of the server in Go. A
//! [`ShardDirector`] holds them, by their id: a call gets its [`Shard`] there, and then calls it,
//! with the trait of who calls. The arguments and the results, such as [`Leadership`] and
//! [`FencedHead`], are of the crate: the data server decodes the calls into them, and encodes the
//! results into the responses.
//!
//! The state of a shard is the role that it has in its term, as Go's leader and follower controllers:
//! `NotMember` before its first term, `Fenced` between two leaders, a `Follower` of the leader of its
//! term, or its `Leader`, which has the `Quorum`, and sends the entries to the other members with the
//! calls of a [`provider`]. The `Log` and the `Replica`, this member's copy of the shard with its
//! [database](oxia_db), go from one role to the next, open (`storage`).
//!
//! One task alone changes the state (`actor`), by the messages of the coordinator and of the leaders
//! of other servers, one at a time. The clients, and the status, don't wait for it: they take what the
//! shard publishes (`published`).
//!
//! The crate knows nothing of the slots, of the coordinator and of gRPC's servers: the data server
//! (`oxia-slot`) runs their calls on the shards.

#![allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]

mod actor;
mod clients;
mod config;
mod control;
mod director;
mod env;
pub mod error;
mod fenced;
mod follower;
mod handle;
mod leader;
mod log;
mod message;
mod metrics;
mod notmember;
mod promise;
pub mod provider;
mod published;
mod replica;
mod replication;
mod state;
mod status;
mod storage;
mod stream;
mod write_stream;

use std::rc::Rc;

use oxia_proto::io::oxia::proto::v1::{
    ListRequestView, RangeScanRequestView, ReadRequestView, WriteRequest, WriteResponse,
};
use roble::Fs;

pub use self::config::{DEFAULT_SEGMENT_SIZE, DirectorConfig, LogConfig};
pub use self::director::Director;
pub use self::fenced::FencedHead;
pub use self::handle::ShardHandle;
pub use self::leader::{
    FollowerHead, Leadership, NewFollower, Notifications, Observer, SequenceUpdates,
};
pub use self::metrics::LeaderCount;
pub use self::promise::Promise;
pub use self::status::{Role, ShardStatus};
#[cfg(any(test, feature = "test-util"))]
pub use self::stream::LocalClient;
pub use self::stream::{Replies, Requests};
pub use self::write_stream::MAX_WRITE_STREAM_PENDING_WRITES;
/// The features that the shards support, which the server announces to the coordinator.
pub use oxia_db::feature;
/// What the reads of a shard give.
pub use oxia_db::{Gets, Keys, Records};
/// What the coordinator sets for a new term, beyond its number, the range of a split child, the
/// statistics of the database of a shard, and the offset of no entry.
pub use oxia_db::{INVALID_OFFSET, NewTermConfig, SplitRange, Stats};

use self::error::ShardError;

/// The writes of the clients of a shard, which its leader takes in the order in which they come.
pub trait ShardWriter {
    /// Takes `request`, after those of the calls before it, and promises its answer. It waits for
    /// nothing but room to take it: never for the disk, nor for another write.
    ///
    /// # Errors
    ///
    /// Why it doesn't take it. What fails later comes with the promise.
    ///
    /// - [`ShardError::NotLeader`]: it doesn't lead, or its writes are frozen, for a split.
    /// - [`ShardError::Closed`]: the shard is closed.
    /// - [`ShardError::EntryTooLarge`]: the write doesn't fit in a segment of the log.
    async fn write(&self, request: WriteRequest) -> Result<Promise<WriteResponse>, ShardError>;

    /// Writes the requests of a stream, which `next` gives until there is none, and has `answer` take
    /// the response to each, in their order. It writes on while `answer` waits for the client, up to
    /// [`MAX_WRITE_STREAM_PENDING_WRITES`] writes without
    /// their answer: a client that doesn't take the responses has to stop sending.
    ///
    /// It ends after the last response. The shard ends it, wherever it waits, as it follows another
    /// leader, or closes, but not as it leads again in a later term. Dropping it ends it too: the
    /// shard goes on with the writes that it took.
    ///
    /// # Errors
    ///
    /// The first of `next`, of `answer`, and of the writes, as [`write`](Self::write) and its promise
    /// give them. [`ShardError::NotLeader`] if the shard ends it.
    async fn write_stream<E: From<ShardError>>(
        &self,
        next: impl AsyncFnMut() -> Result<Option<WriteRequest>, E>,
        answer: impl AsyncFnMut(WriteResponse) -> Result<(), E>,
    ) -> Result<(), E>;
}

/// What the clients of a shard read it with: the replica of its leader, and the shard itself, which
/// passes their reads on to it.
///
/// A read, by [`read`](Self::read), [`list`](Self::list) or [`range_scan`](Self::range_scan), is a
/// cursor, which reads on as its results are taken. It borrows nothing of the shard, and goes on
/// while that changes its role. It ends with its last result, or as it is dropped, wherever it is.
/// The shard ends it too, with [`DbError::Closed`](oxia_db::DbError::Closed), if it lasts a few
/// seconds after the shard has to close its database, whether its client takes the results or not:
/// for a snapshot, for another sorting of the keys, with the shard or with its server.
///
/// [`sequence_updates`](Self::sequence_updates) and [`notifications`](Self::notifications) go on
/// across the terms that the shard leads. They end at once as it follows another leader, which the
/// client is to ask, or as it closes.
///
/// The shard refuses every read with [`ShardError::NotLeader`] if it doesn't lead, and with
/// [`ShardError::Closed`] once it is closed.
pub trait ShardReader {
    /// The file system of the database.
    type Fs: Fs + 'static;

    /// The records of the gets of `request`, in their order, as Go's `Read`.
    ///
    /// # Errors
    ///
    /// If the shard refuses it.
    async fn read<'request>(
        &self,
        request: &'request ReadRequestView<'request>,
    ) -> Result<Gets<'request, Self::Fs>, ShardError>;

    /// The keys in the range of `request`, as Go's `List`, through the index that it names, if any:
    /// those of the records as they are when it starts. The cursor
    /// [says](Keys::is_end_inclusive) whether the end that the request asks to include is one.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the database.
    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<Self::Fs>, ShardError>;

    /// The records in the range of `request`, as Go's `RangeScan`, and as [`list`](Self::list)
    /// gives their keys.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the database.
    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<Self::Fs>, ShardError>;

    /// The last key of the sequence `key`, as Go's `GetSequenceUpdates`: first the one that the
    /// database holds, if any, then the key of every write that commits one, of those that came
    /// meanwhile only the last.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the read of the last key.
    async fn sequence_updates(&self, key: &[u8]) -> Result<SequenceUpdates, ShardError>;

    /// The notifications of the writes after the offset `after`, as Go's `GetNotifications`, but
    /// for those that the retention deleted already, or of the writes to come, without an offset.
    /// They keep the database open through a read only, not while they wait for the next write.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and [`ShardError::NotificationsNotEnabled`]: the term has none.
    async fn notifications(
        &self,
        after: Option<i64>,
    ) -> Result<Notifications<Self::Fs>, ShardError>;
}

/// The sessions of the clients of a shard, which its leader has: in any other role, it refuses them
/// with [`ShardError::NotLeader`].
pub trait ShardSession {
    /// Creates a session of the client `identity`, as Go's `CreateSession`, and returns its id. Its
    /// key, which holds its metadata, is written in the entry whose offset is its id, and it
    /// expires unless it gets a keep-alive within `timeout_ms`. The leader goes on with it without
    /// the caller: the session is there all the same, until it expires.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidSessionTimeout`]: the timeout is out of bounds.
    /// - Those of [`write`](ShardWriter::write).
    async fn create_session(&self, timeout_ms: u32, identity: &[u8]) -> Result<i64, ShardError>;

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], and [`ShardError::SessionNotFound`]: the session isn't live.
    async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError>;

    /// Closes the session `session_id`, as Go's `CloseSession`: its key is deleted, which deletes
    /// its ephemeral records. The leader goes on with it without the caller.
    ///
    /// # Errors
    ///
    /// Those of [`keep_alive`](Self::keep_alive) and [`write`](ShardWriter::write).
    async fn close_session(&self, session_id: i64) -> Result<(), ShardError>;
}

/// What the coordinator calls a shard with, whatever its role: it moves the shard between terms and
/// roles. The leader alone takes [`add_follower`](Self::add_follower),
/// [`remove_observer`](Self::remove_observer) and [`freeze`](Self::freeze).
pub trait ShardControl {
    /// Fences the shard in `term`, as Go's `NewTerm`: it stops leading or following the term
    /// before, records the term, with `config`, if the call has one, and returns where its log ends
    /// and its commit offset, for the election. Without a `term`, it is the one after the shard's,
    /// for a server that has no coordinator to number them.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidTerm`]: the term is before the shard's.
    /// - [`ShardError::InvalidStatus`]: the shard leads the term already.
    /// - [`ShardError::UnsupportedFeatures`]: the term pins features that this binary doesn't
    ///   support.
    /// - [`ShardError::Unavailable`]: the database didn't take the key sorting of the term, which
    ///   leaves it as it was, or the database or the log failed.
    /// - Those of the database and of the log, which the first call to a shard opens.
    async fn new_term(
        &self,
        namespace: &str,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError>;

    /// Leads the shard in the term of `leadership`, as Go's `BecomeLeader`: it attaches each of its
    /// followers, once it truncates the follower's log where it diverges from its own, commits the
    /// entries of its log, applies those that its database doesn't hold, and serves the clients
    /// from then on. The shard stays fenced on a failure. Dropped, it waits for the followers no
    /// longer, and ends, as Go's with the context of its call.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidStatus`]: the shard has no term, or leads it already.
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's, or a follower's head entry has a
    ///   later term than the leader's.
    /// - [`ShardError::FollowerAhead`]: a follower committed entries that the leader doesn't have.
    /// - [`ShardError::Rpc`]: the truncation of a follower failed.
    /// - [`ShardError::TooManyFollowers`]: the replication factor has no room for all of them.
    /// - [`ShardError::MissingFeatures`]: the database enabled features that the ensemble doesn't
    ///   support.
    /// - [`ShardError::Cancelled`]: a later term or a deletion came as it waited for its followers.
    /// - Those of the database and of the log, and of the entries that don't apply.
    async fn become_leader(
        &self,
        namespace: &str,
        leadership: Leadership,
    ) -> Result<(), ShardError>;

    /// Attaches `new_follower` to the shard, which leads its term, as Go's `AddFollower`: once the
    /// leader truncates the follower's log where it diverges from its own, it sends the follower
    /// the entries it misses. A follower already attached is left as it is.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::FollowerMissingFeatures`]: the follower doesn't support the features that
    ///   the shard requires.
    /// - [`ShardError::AllFollowersAttached`]: the replication factor has no room for another one.
    /// - [`ShardError::SplitFilterPending`]: the shard can't split yet.
    /// - Those of a follower that [`become_leader`](Self::become_leader) attaches.
    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError>;

    /// Detaches from the shard, which leads `term`, the observer `follower` of `target_shard`, as
    /// Go's `RemoveObserver`. One not attached is left as it is.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], and [`ShardError::InvalidTerm`]: the term isn't the shard's.
    async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError>;

    /// Freezes the writes of the shard, which leads `term`, or ends the freeze, as Go's `Freeze`. A
    /// frozen leader refuses them with [`ShardError::NotLeader`], so that the clients route them
    /// again, while its followers and observers still get its log. A new term ends the freeze.
    ///
    /// Returns the head offset. A freeze waits until the writes before it are durable, for this to
    /// be the last: a split has the children reach it before their parent is fenced.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], and [`ShardError::InvalidTerm`]: the term isn't the shard's.
    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError>;

    /// The status of the shard, as Go's `GetStatus`. While a change is under way, it is the one
    /// from before it, but that a leader that ends doesn't say that it leads.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotMember`]: the files of the shard aren't open.
    async fn get_status(&self) -> Result<ShardStatus, ShardError>;

    /// Deletes the shard in `term`, as Go's `DeleteShard`, with its log and its database. The
    /// caller then has the director [forget](ShardDirector::remove) the shard.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidTerm`]: the term is before the shard's.
    /// - Those of the log and of the database. What is left opens again for the next call.
    async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError>;
}

/// What the leader of a shard, on another server, calls this member with: a fenced shard, or a
/// follower. A leader of the same term steps down for it.
///
/// It is what a follower takes from its leader. What a leader calls its followers with is a
/// [`ReplicationProvider`](provider::ReplicationProvider).
pub trait ShardReplication {
    /// Truncates the log after `head_offset`, which the leader of `term` chose, as Go's `Truncate`,
    /// and makes the fenced shard a follower. Returns the offset of the last entry left. A leader
    /// of the term steps down first.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Replicating`]: a replication stream is open.
    /// - [`ShardError::InvalidStatus`]: the shard isn't fenced.
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's.
    /// - [`ShardError::TruncateBelowCommitOffset`]: the head is before the entries applied to the
    ///   database.
    /// - [`ShardError::Unavailable`]: the log failed.
    async fn truncate(
        &self,
        namespace: &str,
        term: i64,
        head_offset: i64,
    ) -> Result<i64, ShardError>;

    /// Serves the replication stream of the leader of the shard in `term`, or of a leader that
    /// doesn't send its term when it is -1, as Go's `AppendEntries`: the shard appends the entries
    /// that the leader sends, and acks them once durable, until the stream ends. A stream of the
    /// leader of the term replaces the one it opened before. A leader of the term steps down first.
    /// A stream of the parent of a split has the range of the child, `split`: the shard keeps what
    /// is in it of the entries that it applies, until its next term.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotMember`]: the shard has no term yet.
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's, or an entry's is not.
    /// - [`ShardError::Replicating`]: a leader without a term opens a stream while another is open.
    /// - [`ShardError::InvalidNextOffset`]: an entry doesn't follow the last one.
    /// - [`ShardError::StreamEnded`]: the stream was replaced, or the shard got a new term or
    ///   closed, or the leader is gone.
    /// - Those of the log.
    async fn append_entries(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError>;

    /// Installs the snapshot that the leader of `term` sends, as Go's `InstallSnapshot`: once its
    /// last chunk is there, it replaces the log and the database, answers the commit offset of the
    /// snapshot, and makes the shard a follower. Until then, an install that fails leaves the shard
    /// fenced with all that it had, and after that with the database that is on disk, whole.
    /// `split` is as for [`append_entries`](Self::append_entries).
    ///
    /// # Errors
    ///
    /// - [`ShardError::Replicating`]: a replication stream is open.
    /// - [`ShardError::InvalidTerm`]: the snapshot's term isn't the shard's.
    /// - [`ShardError::Unavailable`]: the stream, the log, the database, or the snapshot's files
    ///   failed, or a later term, a deletion or the next snapshot came as it waited for a chunk.
    async fn install_snapshot(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError>;
}

/// A shard of a data slot on this member, with the traits of all of its callers. The methods here are
/// for its slot.
///
/// The calls of the coordinator and of the leaders of other servers open it, and move it from one
/// role to the next, one at a time, in the order in which they come. A call goes on to its end even
/// if its caller goes away, but for [`become_leader`](ShardControl::become_leader). A later
/// [term](ShardControl::new_term) goes ahead of the calls that wait. The one under way ends early
/// for it, if it waits for another server, and so it does for the
/// [deletion](ShardControl::delete) of the shard, and for the next
/// [snapshot](ShardReplication::install_snapshot) of the same leader.
///
/// Once it is [closed](Self::close), or [deleted](ShardControl::delete), or once the server closes,
/// it refuses every call, with [`ShardError::Closed`].
pub trait Shard:
    ShardWriter + ShardReader + ShardSession + ShardControl + ShardReplication
{
    /// The id of the shard.
    #[must_use]
    fn id(&self) -> i64;

    /// Closes the shard, as the server shuts down. Closing it again does nothing.
    ///
    /// # Errors
    ///
    /// Those of the log and of the database, which are logged too: both close even if one of them
    /// fails to. [`ShardError::Closed`] if a task that had them panicked. It closes all the same.
    async fn close(&self) -> Result<(), ShardError>;
}

/// The shards of a data slot, by their id, as Go's `ShardsDirector`. It only holds them: a call
/// gets its shard here, and then calls it.
pub trait ShardDirector {
    /// What it holds.
    type Shard: Shard;

    /// The shard `id`, which must have the role `role`, if one is given.
    ///
    /// A call of a client gives the leader's, and hears at once that the client has to go
    /// elsewhere. The calls that change the shard give none: it takes them in their order, and
    /// checks its role as each of them starts.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotMember`]: the slot doesn't run the shard.
    /// - [`ShardError::NotLeader`]: `role` is the leader's: the shard has another, or isn't here.
    /// - [`ShardError::InvalidStatus`]: `role` is another one, which the shard doesn't have.
    /// - [`ShardError::Closed`]: the server closes, and the shard isn't here; or the shard is
    ///   closed, for a call with a role.
    fn get(&self, id: i64, role: Option<Role>) -> Result<Rc<Self::Shard>, ShardError>;

    /// The shard `id`, which the slot runs from now on, if it didn't. The calls to it open its log
    /// and its database.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`] once the server closes.
    fn get_or_create(&self, id: i64) -> Result<Rc<Self::Shard>, ShardError>;

    /// Forgets the shard `id`, once it is [deleted](ShardControl::delete).
    fn remove(&self, id: i64);

    /// Closes the shards, all together, then the calls to the followers. Every shard refuses its
    /// calls from the start. One that fails to close is logged, and is closed all the same. They
    /// stay here, for the late calls to hear that they are closed, and no other comes. Closing them
    /// again does nothing.
    async fn close(&self);
}

// The tests of a shard through its API, and what the tests of the other modules, and of the crates that
// build on this one, run on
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
#[path = "test/lib/mod.rs"]
pub mod tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
