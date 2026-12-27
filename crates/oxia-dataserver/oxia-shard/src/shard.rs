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

//! A shard on this server: what everyone holds of it, and how it starts and closes. `shard_control` has
//! how it changes.

use std::cell::RefCell;
use std::rc::Rc;
use std::{fmt, io};

use oxia_async::{CancellationToken, Tasks};
#[cfg(any(test, feature = "test-util"))]
use oxia_db::WeakDbReader;
use oxia_db::{Database, DatabaseReader};
use oxia_key::compare::Encoder;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, UpDownCounter, labels_for_shard, new_latency_histogram,
    new_sync_gauge,
};
use roble::Fs;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

use crate::error::ShardError;
#[cfg(any(test, feature = "test-util"))]
use crate::log::LogReader;
use crate::log::{Log, WatchedOffset};
use crate::messages::{ControlChange, ReplicationChange};
use crate::replication::ReplicationProvider;
use crate::state::{CommitOffset, OpenFiles};
use crate::view::View;
use crate::{DirectorConfig, LeaderCount};

/// A shard of a [`Director`](crate::Director), on this server, beside its other members on theirs. It
/// has the traits of all of its callers. The clients take what it shows, and the other calls are
/// changes for its control loop to make.
///
/// The calls of the coordinator and of the leaders of other servers open it, and move it from one
/// state to the next, one at a time. Those that wait start in the order in which they came, but the
/// coordinator's go ahead of the leaders', and the latest [term](crate::ShardControl::new_term) after
/// the shard's ahead of them all. A call goes on to its end even if its caller goes away, but for
/// [`become_leader`](crate::ShardControl::become_leader). The one under way ends early for a later
/// term, if it waits for another server, and so it does for the
/// [deletion](crate::ShardControl::delete) of the shard, and for the next
/// [snapshot](crate::ShardReplication::install_snapshot) of the same leader.
///
/// Once it is [closed](Self::close), or [deleted](crate::ShardControl::delete), or once its director
/// closes or is dropped, it refuses every call, with [`ShardError::Closed`].
///
/// This is a handle, whose clones are the same shard: its director has one, and so do its calls, its
/// control loop, and the parts of its state. The shard doesn't end as they are dropped.
pub struct Shard<F: Fs, R> {
    pub(crate) inner: Rc<ShardInner<F, R>>,
}

/// What a shard has, but for its [state](ShardState), which its control loop alone has.
pub(crate) struct ShardInner<F: Fs, R> {
    pub(crate) id: i64,
    /// The one of the call that made it, where its files are.
    pub(crate) namespace: String,
    /// The configuration of its director.
    pub(crate) config: Rc<DirectorConfig<F, R>>,
    /// The control loop. The context is a child of the director's, and the parent of those of the parts:
    /// once it is cancelled, the shard is closed, or closes. It answers no call from then on: another
    /// member may lead it since, and what this one has is then old.
    ///
    /// No part of the shard waits for its [close](Shard::close): the loop waits for the part.
    pub(crate) tasks: Tasks,
    /// What the shard shows. A change of it leaves the one from before until its next state begins. A
    /// leader is the exception: it takes its own down before anything else as it stops, for its
    /// clients, and for a coordinator that checks that the shard has one.
    ///
    /// The leader's has a handle on the quorum, which has one on the shard: the control loop takes it down
    /// as it ends.
    pub(crate) view: RefCell<View<F, R>>,
    /// The context of the streams of the clients, as the one of Go's leader controller, in that of the
    /// shard: the streams go on across the terms that this member leads. Once the shard follows another
    /// leader, another takes its place, for the streams of the next time that it leads.
    pub(crate) streams: RefCell<Rc<CancellationToken>>,
    /// The latency of the writes of a leader, from the proposal to the answer.
    pub(crate) write_latency: LatencyHistogram,
    /// The latency of the appends of a follower.
    pub(crate) append_latency: LatencyHistogram,
    /// The checksum of the database, once it applied a control request. In every state, as Go's
    /// controllers: a member that diverges shows in it.
    pub(crate) checksum: SyncGauge,
    /// The CRC of the record of that request in the log.
    pub(crate) wal_checksum: SyncGauge,
    /// Counts the shards of the slot that lead.
    pub(crate) leaders: LeaderCount,
    /// The control path, to the control loop: what the coordinator asks for, and what the leaders
    /// on other servers do. The data of the shard has no channel here: the clients' reads and
    /// writes call the leader, and the entries of a stream go to its worker, so that only the start
    /// of a stream comes as a change.
    ///
    /// No part of the shard sends a change and waits for its answer: the loop, or the change under way,
    /// waits for the part.
    pub(crate) control: UnboundedSender<Box<ControlChange>>,
    pub(crate) replication: UnboundedSender<Box<ReplicationChange>>,
    /// The database and the log since the files opened last, for the tests, which look at them in any
    /// state.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) files: RefCell<Option<(WeakDbReader<F>, LogReader)>>,
}

impl<F: Fs, R> Clone for Shard<F, R> {
    fn clone(&self) -> Self {
        let inner = Rc::clone(&self.inner);
        Shard { inner }
    }
}

impl<F: Fs, R> fmt::Debug for Shard<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shard")
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// The shard `id` of `namespace`, of the director of `config`, which no call opened yet, and
    /// its control loop. `ctx` is its context, whose parent ends it. It counts itself in
    /// `leaders_count` or in `followers_count`, and in `leaders` while it serves its clients.
    pub(crate) fn new(
        ctx: CancellationToken,
        id: i64,
        namespace: &str,
        config: Rc<DirectorConfig<F, R>>,
        leaders: LeaderCount,
        leaders_count: Rc<UpDownCounter>,
        followers_count: Rc<UpDownCounter>,
    ) -> Self {
        let (control, of_control) = unbounded_channel();
        let (replication, of_replication) = unbounded_channel();
        let labels = labels_for_shard(namespace, id);
        let latency = |name, description| new_latency_histogram(name, description, &labels);
        let gauge = |name, description| new_sync_gauge(name, description, Unit::NONE, &labels);
        let tasks = Tasks::new(ctx);
        let inner = ShardInner {
            id,
            namespace: namespace.to_owned(),
            config,
            view: RefCell::new(View::Closed),
            streams: RefCell::new(Rc::new(tasks.ctx().child_token())),
            write_latency: latency(
                "oxia_server_leader_write_latency",
                "Latency for write operations in the leader",
            ),
            append_latency: latency(
                "oxia_server_follower_write_latency",
                "Latency for write operations in the follower",
            ),
            checksum: gauge(
                "oxia_dataserver_db_checksum_count",
                "The current DB checksum value",
            ),
            wal_checksum: gauge(
                "oxia_dataserver_wal_checksum_count",
                "The current WAL checksum value",
            ),
            tasks,
            leaders,
            control,
            replication,
            #[cfg(any(test, feature = "test-util"))]
            files: RefCell::default(),
        };
        let shard = Shard {
            inner: Rc::new(inner),
        };
        let control_loop = shard.clone().run_control_loop(
            of_control,
            of_replication,
            leaders_count,
            followers_count,
        );
        shard.inner.tasks.spawn(control_loop);
        shard
    }

    /// Closes the shard, as the server shuts down, and waits until its files are closed. One that fails
    /// to close is logged, and is closed all the same. Closing it again does nothing.
    pub async fn close(&self) {
        self.inner.tasks.close().await;
    }

    /// Opens the database of the shard, in its namespace, with the key sorting `key_sorting`, or with its
    /// own without one, then its log. They stay open from one state to the next: only a snapshot, or
    /// another key sorting, replaces them, and only a failure has them open again.
    ///
    /// The database opens first, and closes last: the log opens after the last entry that the database
    /// applied, so that its recovery discards only entries past that one, and has the database flushed
    /// before it trims.
    ///
    /// The two belong together, whenever the process dies: a snapshot that takes the place of the
    /// database makes the log void as it does, and the next open removes that one first.
    pub(crate) async fn open_files(
        &self,
        key_sorting: Option<Encoder>,
    ) -> Result<OpenFiles<F>, ShardError> {
        let ShardInner {
            id,
            namespace,
            config,
            ..
        } = &*self.inner;
        let (databases, log_config) = (&config.databases, &config.log_config);
        let remove_log = async || {
            tracing::info!(
                namespace,
                shard = id,
                "Removing the wal of the replaced database"
            );
            let removed = Log::remove(log_config, namespace, *id).await;
            removed.map_err(|error| error.change_failed("failed to delete WAL"))
        };
        let finished = databases.finish_install(namespace, *id, remove_log);
        finished.await?;
        let db = databases.open(namespace, *id, key_sorting).await?;
        let applied = WatchedOffset::at(db.reader().applied_offset());
        let commit = CommitOffset::at(applied.get());
        // Weak: the database closes once its last reader is dropped, and whoever still reads the log keeps
        // this with it
        let weak = db.reader().downgrade();
        // The database keeps no log of its own: a crash loses what its memtables hold, which it applies
        // again from this one. Once it has closed, it has nothing left to flush
        let flush = async move || match weak.upgrade() {
            Some(db) => db.flush().await.map_err(io::Error::other),
            None => Ok(()),
        };
        let log = Log::open(
            log_config,
            &config.log_buffer,
            namespace,
            *id,
            &applied,
            commit.committed(),
            flush,
        );
        match log.await {
            Ok(log) => {
                #[cfg(any(test, feature = "test-util"))]
                (self.inner.files).replace(Some((db.reader().downgrade(), log.reader().clone())));
                Ok((log, db, commit))
            }
            Err(error) => {
                let _ = db.close().await;
                Err(error)
            }
        }
    }
}
