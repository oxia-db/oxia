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
//! calls of [`transport`]. The `Log` and the [database](oxia_ds_db) go from one state to the
//! next, open (`log`), and one worker applies the one to the other in every state with a term
//! (`apply_worker`).
//!
//! There are two paths into a shard:
//!
//! - the clients read and write directly, by the leader that the shard has, and wait for no change.
//!   Neither does the status;
//! - the coordinator, and the leaders on other servers, change the shard. The changes have its state one
//!   at a time, in the order in which they came. `state` has what each does in each state, as a table.
//!
//! The crate knows nothing of the slots, of the coordinator and of gRPC's servers: the data server
//! (`oxia-ds-slot`) runs their calls on the shards.

#![allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]

mod config;
mod director;
pub mod error;
mod handler;
mod log;
mod log_trimmer;
mod shard;
mod state;
mod status;
pub mod transport;

use enum_dispatch::enum_dispatch;
use futures_util::Stream;
use futures_util::stream::LocalBoxStream;
use oxia_async::CancellationToken;
use oxia_proto::io::oxia::proto::v1::{
    ListRequestView, RangeScanRequestView, ReadRequestView, WriteRequest, WriteResponse,
};
use oxia_proto::replication::EntryId;
use oxia_stream::{Replies, Requests};
use roble::Fs;
use tokio::sync::MutexGuard;

pub use self::config::{DEFAULT_SEGMENT_SIZE, DirectorConfig, LogConfig};
pub use self::director::{Director, LeaderCount};
pub use self::shard::Shard;
pub use self::state::fenced::FencedHead;
pub use self::state::leader::{
    FollowerHead, Leadership, MAX_WRITE_STREAM_PENDING_WRITES, NewFollower, Notifications,
    Observer, Promise, SequenceUpdates,
};
pub use self::status::{Role, ShardStatus};
/// The features that the shards support, which the server announces to the coordinator.
pub use oxia_ds_db::feature;
/// What the reads of a shard give.
pub use oxia_ds_db::{Gets, Keys, Records};
/// What the coordinator sets for a new term, beyond its number, the range of a split child, the
/// statistics of the database of a shard, and the offset of no entry.
pub use oxia_ds_db::{INVALID_OFFSET, NewTermConfig, SplitRange, Stats};

use self::error::ShardError;
use self::log::Log;
use self::transport::ReplicationProvider;
// The states, for `enum_dispatch`, which has them take the calls below: it writes its code where it finds the last
// of the two, the traits and their enum. So the traits stay below the `mod` lines
use self::shard::Storage;
use self::state::fenced::Fenced;
use self::state::follower::Follower;
use self::state::leader::Leader;
use self::state::notmember::NotMember;
use self::state::{Changed, ShardStateInner};

/// The role of a shard, which every one of its callers can ask for. The calls that only one role takes tell it to
/// those who come to another.
#[enum_dispatch]
pub trait ShardRole {
    /// The role of the shard in its term, as the others see it.
    fn role(&self) -> Role;
}

/// The writes of the clients of a shard, which its leader takes in the order in which they come. In any other
/// role, it refuses them with [`ShardError::NotLeader`].
#[enum_dispatch]
pub trait ShardWriter: ShardRole {
    /// Takes `request`, and promises its answer. It waits for nothing but room to take it: never for
    /// the disk. A caller who needs an order waits for a call before it makes the next.
    ///
    /// # Errors
    ///
    /// Why it doesn't take it. What fails later comes with the promise.
    ///
    /// - [`ShardError::NotLeader`]: it doesn't lead, or its writes are frozen, for a split.
    /// - [`ShardError::Closed`]: the shard is closed.
    /// - [`ShardError::EntryTooLarge`]: the write doesn't fit in a segment of the log.
    async fn write(&self, _request: WriteRequest) -> Result<Promise<WriteResponse>, ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// The responses to the writes of `requests`, in their order: it takes them one after the other, and up to
    /// [`MAX_WRITE_STREAM_PENDING_WRITES`] of them before the first has
    /// its response. It does so only while it is polled.
    ///
    /// It ends after the last response, or with the first error: of `requests`, or of a write, as
    /// [`write`](Self::write) and its promise give it. The shard ends it, with
    /// [`ShardError::NotLeader`], with the term that it leads, also if it leads the next one: after the
    /// responses to the writes that the term applied. Dropped, it leaves the writes that it took to the
    /// shard, which goes on with them.
    ///
    /// # Errors
    ///
    /// Why it takes none: [`ShardError::NotLeader`], and [`ShardError::Closed`].
    async fn write_stream<'requests, E: From<ShardError> + 'requests>(
        &self,
        _requests: impl Stream<Item = Result<WriteRequest, E>> + 'requests,
    ) -> Result<LocalBoxStream<'requests, Result<WriteResponse, E>>, ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }
}

/// What the clients of a shard read it with: its leader, and the shard itself, which
/// passes their reads on to it.
///
/// What a read gives isn't a `Stream`, whose items own what they have: each result lends from the
/// buffer of the database until the next one is taken, without a copy.
///
/// A read, by [`read`](Self::read), [`list`](Self::list) or [`range_scan`](Self::range_scan), is a
/// cursor, which reads on as its results are taken. It borrows nothing of the shard, and goes on
/// while that changes its role. It ends with its last result, or as it is dropped, wherever it is.
/// The shard ends it too, with [`DbError::Closed`](oxia_ds_db::DbError::Closed), if it lasts a few
/// seconds after the shard has to close its database, whether its client takes the results or not:
/// for a snapshot, for another sorting of the keys, with the shard or with its server.
///
/// [`sequence_updates`](Self::sequence_updates) and [`notifications`](Self::notifications) end at
/// once with the term that the shard leads, though it may lead the next one too: the client asks the
/// leader again.
///
/// The shard refuses every read with [`ShardError::NotLeader`] if it doesn't lead, and with
/// [`ShardError::Closed`] once it is closed.
#[enum_dispatch]
pub trait ShardReader<F: Fs + 'static>: ShardRole {
    /// The records of the gets of `request`, in their order, as Go's `Read`.
    ///
    /// # Errors
    ///
    /// If the shard refuses it.
    async fn read<'request>(
        &self,
        _request: &'request ReadRequestView<'request>,
    ) -> Result<Gets<'request, F>, ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// The keys in the range of `request`, as Go's `List`, through the index that it names, if any:
    /// those of the records as they are when it starts. The cursor
    /// [says](Keys::is_end_inclusive) whether the end that the request asks to include is one.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the database.
    async fn list(&self, _request: &ListRequestView<'_>) -> Result<Keys<F>, ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// The records in the range of `request`, as Go's `RangeScan`, and as [`list`](Self::list)
    /// gives their keys.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the database.
    async fn range_scan(
        &self,
        _request: &RangeScanRequestView<'_>,
    ) -> Result<Records<F>, ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// The last key of the sequence `key`, as Go's `GetSequenceUpdates`: first the one that the
    /// database holds, if any, then the key of every write that commits one, of those that came
    /// meanwhile only the last.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the read of the last key.
    async fn sequence_updates(&self, _key: &[u8]) -> Result<SequenceUpdates, ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// The notifications of the writes after the offset `after`, as Go's `GetNotifications`, but
    /// for those that the retention deleted already, or of the writes to come, without an offset.
    /// They keep the database open through a read only, not while they wait for the next write.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and [`ShardError::NotificationsNotEnabled`]: the term has none.
    async fn notifications(&self, _after: Option<i64>) -> Result<Notifications<F>, ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }
}

/// The sessions of the clients of a shard, which its leader has: in any other role, it refuses them
/// with [`ShardError::NotLeader`].
#[enum_dispatch]
pub trait ShardSession: ShardRole {
    /// Creates a session of the client `identity`, as Go's `CreateSession`, and returns its id. Its
    /// key, which holds its metadata, is written in the entry whose offset is its id, and it
    /// expires unless it gets a keep-alive within `timeout_ms`. The leader goes on with it without
    /// the caller: the session is there all the same, until it expires.
    ///
    /// # Errors
    ///
    /// - [`ShardError::SessionTimeoutInvalid`]: the timeout is out of bounds.
    /// - Those of [`write`](ShardWriter::write).
    async fn create_session(&self, _timeout_ms: u32, _identity: &[u8]) -> Result<i64, ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], and [`ShardError::SessionNotFound`]: the session isn't live.
    async fn keep_alive(&self, _session_id: i64) -> Result<(), ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// Closes the session `session_id`, as Go's `CloseSession`: its key is deleted, which deletes
    /// its ephemeral records. The leader goes on with it without the caller.
    ///
    /// # Errors
    ///
    /// Those of [`keep_alive`](Self::keep_alive) and [`write`](ShardWriter::write).
    async fn close_session(&self, _session_id: i64) -> Result<(), ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }
}

/// What the coordinator calls a shard with, whatever its role: it moves the shard between terms and
/// roles. The leader alone takes [`add_follower`](Self::add_follower),
/// [`remove_observer`](Self::remove_observer) and [`freeze`](Self::freeze).
///
/// Whoever calls it doesn't drop a call that it has begun, which would cut a change of the shard halfway.
pub trait ShardControl: ShardRole {
    /// Fences the shard in `term`, as Go's `NewTerm`: it stops leading or following the term
    /// before, records the term, with `config`, if the call has one, and returns where its log ends
    /// and its commit offset, for the election. Without a `term`, it is the one after the shard's,
    /// for a server that has no coordinator to number them. It waits for an election that runs, which can take until
    /// the caller of that is gone.
    ///
    /// # Errors
    ///
    /// - [`ShardError::TermInvalid`]: the term is before the shard's.
    /// - [`ShardError::RoleInvalid`]: the shard leads the term already.
    /// - [`ShardError::TermFeaturesUnsupported`]: the term pins features that this binary doesn't
    ///   support.
    /// - [`ShardError::ChangeFailed`]: the database didn't take the key sorting of the term, which
    ///   leaves it as it was, or the database or the log failed.
    /// - Those of the database and of the log, which the first call to a shard opens.
    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError>;

    /// Leads the shard in the term of `leadership`, as Go's `BecomeLeader`: it attaches each of its
    /// followers, once it truncates the follower's log where it diverges from its own, commits the
    /// entries of its log, applies those that its database doesn't hold, and serves the clients
    /// from then on. The shard stays fenced on a failure. It waits for the followers no longer than `ctx`
    /// lasts, as Go's: its caller cancels that as it goes away, for the calls that wait behind this one: a later
    /// [term](Self::new_term) and the [deletion](Self::delete) of the shard wait for it. The close of the shard
    /// ends it too.
    ///
    /// # Errors
    ///
    /// - [`ShardError::RoleInvalid`]: the shard has no term, or leads it already.
    /// - [`ShardError::TermInvalid`]: the term isn't the shard's, or a follower's head entry has a
    ///   later term than the leader's.
    /// - [`ShardError::FollowerAhead`]: a follower committed entries that the leader doesn't have.
    /// - [`ShardError::FollowerCallFailed`]: the truncation of a follower failed.
    /// - [`ShardError::TooManyFollowers`]: the replication factor has no room for all of them.
    /// - [`ShardError::EnsembleFeaturesMissing`]: the database enabled features that the ensemble doesn't
    ///   support.
    /// - [`ShardError::Cancelled`]: `ctx` was cancelled as it waited for its followers.
    /// - Those of the database and of the log, and of the entries that don't apply.
    async fn become_leader(
        &self,
        ctx: &CancellationToken,
        leadership: Leadership,
    ) -> Result<(), ShardError>;

    /// Attaches `new_follower` to the shard, which leads its term, as Go's `AddFollower`: once the
    /// leader truncates the follower's log where it diverges from its own, it sends the follower
    /// the entries it misses. A follower already attached is left as it is.
    ///
    /// It waits for its turn, behind the other followers that join, no longer than `ctx` lasts, which its caller
    /// cancels as it goes away. Once it has its turn, it goes on without its caller: the follower truncates its log
    /// all the same, and refuses to do it again in the term. The term ends it, and so does the time that the follower
    /// has for its answer.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::FollowerFeaturesMissing`]: the follower doesn't support the features that
    ///   the shard requires.
    /// - [`ShardError::AllFollowersAttached`]: the replication factor has no room for another one.
    /// - [`ShardError::SplitFilterPending`]: the shard can't split yet.
    /// - Those of a follower that [`become_leader`](Self::become_leader) attaches.
    async fn add_follower(
        &self,
        ctx: &CancellationToken,
        new_follower: NewFollower,
    ) -> Result<(), ShardError>;

    /// Detaches from the shard, which leads `term`, the observer `follower` of `target_shard`, as
    /// Go's `RemoveObserver`. One not attached is left as it is. It waits for its turn as
    /// [`add_follower`](Self::add_follower) does, no longer than `ctx` lasts.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], and [`ShardError::TermInvalid`]: the term isn't the shard's.
    async fn remove_observer(
        &self,
        ctx: &CancellationToken,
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
    /// [`ShardError::NotLeader`], and [`ShardError::TermInvalid`]: the term isn't the shard's.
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
    /// - [`ShardError::TermInvalid`]: the term is before the shard's.
    /// - Those of the log and of the database. What is left opens again for the next call.
    async fn delete(&self, term: i64) -> Result<(), ShardError>;
}

/// What the leader of a shard, on another server, calls this member with: a fenced shard, or a
/// follower. A leader of the same term steps down for a stream or a truncation, and refuses a snapshot.
///
/// It is what a follower takes from its leader. What a leader calls its followers with is a
/// [`ReplicationProvider`].
///
/// Nor does whoever calls it drop a call that it has begun, as those of [`ShardControl`].
pub trait ShardReplication {
    /// Truncates the log for the leader of `term`, to `head`: its last entry that isn't of a later term
    /// than the last one here. The shard drops the entries after that offset, as in Go's `Truncate`, and
    /// also those of a later term than `head`, if that has a term. The leader has none of them. Returns
    /// the last entry left, or, if none is, the offset of the last one in the database, without a term. A
    /// leader of the term steps down first.
    ///
    /// The fenced shard becomes a follower, unless the entry left is of an earlier term than `head`: the
    /// leader may have another one there, and then truncates the shard again.
    ///
    /// # Errors
    ///
    /// - [`ShardError::StreamAlreadyOpen`]: a replication stream is open.
    /// - [`ShardError::RoleInvalid`]: the shard isn't fenced.
    /// - [`ShardError::TermInvalid`]: the term isn't the shard's.
    /// - [`ShardError::TruncateBelowCommitOffset`]: that drops entries applied to the database.
    /// - [`ShardError::ChangeFailed`]: the log failed, or ends before `head`.
    async fn truncate(&self, term: i64, head: EntryId) -> Result<EntryId, ShardError>;

    /// Serves the replication stream of the leader of the shard in `term`, as Go's `AppendEntries`: the shard
    /// appends the entries that the leader sends, and acks them once durable, until the stream ends. It returns
    /// once the stream has begun, for the shard to take other calls: the promise is kept as it ends. A stream
    /// of the leader of the term replaces the one it opened before. A leader of the term steps down first. A
    /// stream of the parent of a split has the range of the child, `split`: the shard keeps what is in it of
    /// the entries that it applies, until its next term.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotMember`]: the shard has no term yet.
    /// - [`ShardError::TermInvalid`]: the term isn't the shard's.
    ///
    /// With the promise:
    ///
    /// - [`ShardError::TermInvalid`]: the term of an entry isn't the shard's.
    /// - [`ShardError::EntryOffsetInvalid`]: an entry doesn't follow the last one.
    /// - [`ShardError::StreamEnded`]: the stream was replaced, or the shard got a new term or
    ///   closed, or the leader is gone.
    /// - Those of the log.
    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<oxia_async::Promise<Result<(), ShardError>>, ShardError>;

    /// Installs the snapshot that the leader of `term` sends, as Go's `InstallSnapshot`: once its
    /// last chunk is there, it replaces the log and the database, and makes the shard a follower. Returns the
    /// commit offset of the snapshot, or none if the leader ends the stream without a chunk. Until then, the shard goes
    /// on as it was, and takes other calls; if it fails after that, the shard is fenced with the database that is
    /// on disk, whole.
    /// `split` is as for [`append_entries`](Self::append_entries).
    ///
    /// A member that has more than the snapshot, and nothing that the leader may not have, keeps it, and returns
    /// the offset of the snapshot too.
    ///
    /// The snapshot loads beside the state of the shard.
    ///
    /// # Errors
    ///
    /// - [`ShardError::StreamAlreadyOpen`]: a replication stream is open.
    /// - [`ShardError::TermInvalid`]: the snapshot's term isn't the shard's.
    /// - [`ShardError::ChangeFailed`]: the stream, the log, the database, or the snapshot's files
    ///   failed.
    /// - [`ShardError::SnapshotOutdated`]: the shard went past the snapshot as it loaded, or leads the term.
    /// - [`ShardError::Closed`]: the shard was closed, or deleted, meanwhile.
    async fn install_snapshot(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
    ) -> Result<Option<i64>, ShardError>;
}

/// What every state has, for whoever ends it, or looks at how far the shard is, and the calls of the coordinator and
/// of the leaders of other servers, as the shard makes them on it.
///
/// Those that change the shard, [`new_term`](Self::new_term), [`become_leader`](Self::become_leader),
/// [`truncate`](Self::truncate) and [`append_entries`](Self::append_entries), give the next state to the shard, by
/// [`Changed`]. With an error in the place of that, the shard keeps this one: the state refused the change, or its
/// [`close`](Self::close) failed.
#[enum_dispatch]
pub(crate) trait ShardLifecycle<F: Fs + 'static, R: ReplicationProvider + 'static>:
    ShardRole
{
    /// The term, or [`INVALID_TERM`](oxia_ds_db::INVALID_TERM). It tells it also once it has closed.
    fn term(&self) -> i64;

    /// The log, which tells how far it went also once the state has closed. Only a
    /// [`NotMember`](Role::NotMember) can have none.
    fn log(&self) -> Option<&Log>;

    /// Whether the shard has its files open, or a change that had them panicked.
    fn is_open(&self) -> bool {
        self.log().is_some()
    }

    /// The term, if the member has followed its leader, also if it is fenced again in that term since. The
    /// leader then counts on the log, also on its entries of earlier terms: the member told it that it has them.
    fn followed(&self) -> Option<i64> {
        None
    }

    /// Ends what runs in the state, and gives back the files, still open, for the next state. A change that calls it
    /// returns that one, whatever fails then, and the shard [goes on](Shard::change_state) with it.
    ///
    /// Nothing works on them then, but the reads in progress of the clients, which have the only
    /// other handles on the database: what the state appended to the log is durable, or dropped,
    /// and its apply ended between two entries.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: it has closed already, and the change that closed it panicked; or a part of
    /// it did. The shard takes no other change then.
    async fn close(&self) -> Result<Storage<F>, ShardError>;

    /// The turn of a member that joins the leader of `term`, or is removed, before the call for it. It waits no
    /// longer than `caller` lasts: only a call that has its turn goes on without its caller.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead, or the term ended.
    /// - [`ShardError::TermInvalid`]: `term` isn't the shard's.
    /// - [`ShardError::Cancelled`]: the caller is gone.
    async fn joining(
        &self,
        _term: i64,
        _caller: &CancellationToken,
    ) -> Result<MutexGuard<'_, ()>, ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// As [`ShardControl::new_term`].
    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<Changed<F, R, FencedHead>, ShardError>;

    /// As [`ShardControl::become_leader`].
    async fn become_leader(
        &self,
        _ctx: &CancellationToken,
        _leadership: Leadership,
    ) -> Result<Changed<F, R, ()>, ShardError> {
        let role = self.role();
        Err(ShardError::RoleInvalid { role })
    }

    /// As [`ShardControl::add_follower`], in its [turn](Self::joining).
    async fn add_follower(&self, _new_follower: NewFollower) -> Result<(), ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// As [`ShardControl::remove_observer`], in its [turn](Self::joining).
    async fn remove_observer(
        &self,
        _term: i64,
        _follower: &str,
        _target_shard: i64,
    ) -> Result<(), ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// As [`ShardControl::freeze`].
    async fn freeze(&self, _term: i64, _frozen: bool) -> Result<i64, ShardError> {
        let role = self.role();
        Err(ShardError::NotLeader { role })
    }

    /// As [`ShardControl::get_status`].
    async fn get_status(&self) -> Result<ShardStatus, ShardError>;

    /// As [`ShardReplication::truncate`].
    async fn truncate(
        &self,
        term: i64,
        head: EntryId,
    ) -> Result<Changed<F, R, EntryId>, ShardError>;

    /// As [`ShardReplication::append_entries`].
    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<Changed<F, R, oxia_async::Promise<Result<(), ShardError>>>, ShardError>;
}

/// The shards of a data slot, by their id, as Go's `ShardsDirector`. It only holds them: a call
/// gets its shard here, and then calls it.
pub trait ShardDirector {
    /// The file system of the databases of the shards.
    type Fs: Fs + 'static;

    /// What it holds: a handle, whose clones are the same shard.
    type Shard: ShardWriter
        + ShardReader<Self::Fs>
        + ShardSession
        + ShardControl
        + ShardReplication
        + Clone;

    /// The shard `id`, whatever its role: it checks that itself as each call starts.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotMember`]: the slot doesn't run the shard, or no call has made it yet.
    /// - [`ShardError::Closed`]: the same, and the server closes.
    fn get(&self, id: i64) -> Result<Self::Shard, ShardError>;

    /// The shard `id`, for a call that only a leader takes, as Go's `GetLeader`. It refuses the call itself if it
    /// doesn't lead, and one that isn't here is no leader either.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the slot doesn't run the shard, or no call has made it yet.
    /// - [`ShardError::Closed`]: the same, and the server closes.
    fn get_leader(&self, id: i64) -> Result<Self::Shard, ShardError> {
        self.get(id).map_err(|error| match error {
            ShardError::NotMember => ShardError::NotLeader {
                role: Role::NotMember,
            },
            error => error,
        })
    }

    /// The slot has the shard `id`: from now on, until it is [forgotten](Self::remove), a call may make it
    /// here. The table of the server says so, as a shard never runs on two slots.
    fn assign(&self, id: i64);

    /// The shard `id` of `namespace`, which the slot runs from now on, if it didn't. The calls to it open
    /// its log and its database. One that is here already stays in its namespace, whatever the call says,
    /// which is logged.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotMember`]: the slot isn't [assigned](Self::assign) the shard.
    /// - [`ShardError::NamespaceInvalid`]: `namespace` can't name a directory. No shard is made.
    /// - [`ShardError::Closed`] once the server closes.
    fn get_or_create(&self, id: i64, namespace: &str) -> Result<Self::Shard, ShardError>;

    /// Forgets the shard `id`, once it is [deleted](ShardControl::delete). It has to be
    /// [assigned](Self::assign) again before a call makes the next one: a call that was routed to the
    /// deleted one makes none.
    fn remove(&self, id: i64);

    /// Closes the shards, all together, then the calls to the followers. Every shard refuses its
    /// calls from the start. One that fails to close is logged, and is closed all the same. They
    /// stay here, for the late calls to hear that they are closed, and no other comes. Closing them
    /// again does nothing, but waits for the first close. One that is dropped, as the slot drops its shutdown
    /// once its grace is over, goes on with the shards.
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
