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

use crate::Shard;
use crate::log::tests::{TempDir, append_all, databases, log_config_with};
use crate::log::{Log, WatchedOffset};
use crate::state::leader::quorum::quorum::State;
use crate::state::leader::quorum::sender::{
    ReplicationSender, SnapshotMetrics, Target, split_metadata,
};
use crate::state::leader::quorum::votes::{Voter, Votes};
use crate::tests::files::{close_files, open_files};
use fanwal::Log as Wal;
use oxia_async::{CancellationToken, Tasks};
use oxia_metrics::{KeyValue, Unit, labels_for_shard, new_sync_gauge};
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::Append;
use oxia_proto::replication::LogEntry;
use std::cell::{Cell, RefCell};
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};

use std::time::Duration;

use std::path::Path;

use oxia_proto::replication::SnapshotChunk;
use roble::Fs;
use roble::sim::SimFs;

use crate::transport::tests::{FakeReplicationProvider, SnapshotEvent};
use oxia_ds_db::kvstore::tests::metric;
use oxia_ds_db::tests::write;
use oxia_ds_db::{Database, Db, INVALID_OFFSET};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::WriteRequest;

pub(super) use crate::log::tests::NAMESPACE;

pub(super) const SHARD: i64 = 2;

pub(super) struct Env {
    pub(super) fs: SimFs,
    /// The database of a leader of term 1.
    pub(super) db: Rc<Db<SimFs>>,
    shard: Shard<SimFs, FakeReplicationProvider>,
    reader: Log,
    committed: WatchedOffset,
    /// The one of a quorum without a worker: the test moves the log, and votes for the leader.
    state: Rc<RefCell<State>>,
    pub(super) wal: Wal,
    pub(super) provider: Rc<FakeReplicationProvider>,
    pub(super) appended: usize,
}

/// The votes of the leader's term.
pub(super) struct Counted {
    state: Rc<RefCell<State>>,
}

impl Counted {
    /// The leader made the entries up to `offset` durable.
    pub(super) fn lead(&self, offset: i64) {
        let mut state = self.state.borrow_mut();
        state.votes.durable(offset);
        state.count();
    }

    /// The vote of a follower that holds the entries up to `ack_offset`, which the test casts unless
    /// a member has it.
    pub(super) fn voter(&self, ack_offset: i64) -> Voter {
        let mut state = self.state.borrow_mut();
        let slot = state.votes.join(ack_offset).unwrap();
        state.count();
        Voter::new(slot, Rc::clone(&self.state))
    }

    /// How many members hold the entry at `offset`, the leader with them.
    pub(super) fn members_with(&self, offset: i64) -> usize {
        self.state.borrow().votes.members_with(offset)
    }
}

/// A member that the leader sends the entries to, and what it acknowledged.
pub(super) struct Member {
    tasks: Tasks,
    id: String,
}

const ACK_OFFSET: &str = "test_downstream_ack_offset_count";

impl Member {
    pub(super) fn ack_offset(&self) -> i64 {
        let ack_offset = metric(ACK_OFFSET, &[&format!("id=\"{}\"", self.id)]);
        ack_offset.expect("the member is attached") as i64
    }

    pub(super) async fn close(self) {
        self.tasks.close().await;
    }

    /// Closes it, and tells whether its gauge is still there.
    pub(super) async fn close_and_look(self) -> bool {
        self.tasks.close().await;
        metric(ACK_OFFSET, &[&format!("id=\"{}\"", self.id)]).is_some()
    }
}

impl Env {
    /// The votes of the leader's term, whose log is durable up to `durable_offset`, once
    /// those up to `commit_offset` are committed.
    pub(super) fn votes(
        &self,
        replication_factor: u32,
        durable_offset: i64,
        commit_offset: i64,
    ) -> Counted {
        let mut state = self.state.borrow_mut();
        state.commit.as_mut().unwrap().commit(commit_offset);
        state.votes = Votes::new(replication_factor, durable_offset);
        Counted {
            state: Rc::clone(&self.state),
        }
    }

    pub(super) fn commit_offset(&self) -> i64 {
        self.committed.get()
    }

    /// Sends the entries to the follower `f1`, which holds those up to `ack_offset`.
    pub(super) fn follower(&self, votes: &Counted, ack_offset: i64, advertise: bool) -> Member {
        self.follower_named("f1", votes, ack_offset, advertise)
    }

    pub(super) fn follower_named(
        &self,
        name: &str,
        votes: &Counted,
        ack_offset: i64,
        advertise_commit: bool,
    ) -> Member {
        let target = Target::Follower {
            advertise_commit,
            needs_snapshot: false,
        };
        self.attach(name, target, ack_offset, Some(votes.voter(ack_offset)))
    }

    /// Sends the entries to the follower `f1`, which needs a snapshot before them.
    pub(super) fn follower_needing_snapshot(&self, votes: &Counted) -> Member {
        let target = Target::Follower {
            advertise_commit: false,
            needs_snapshot: true,
        };
        let voter = votes.voter(INVALID_OFFSET);
        self.attach("f1", target, INVALID_OFFSET, Some(voter))
    }

    /// Sends the entries to the member `f1` of a split child.
    pub(super) fn observer(&self, ack_offset: i64) -> Member {
        let range = Int32HashRange {
            min_hash_inclusive: 0,
            max_hash_inclusive: 100,
            ..Int32HashRange::default()
        };
        self.observer_named("f1", ack_offset, Some(&range))
    }

    pub(super) fn observer_named(
        &self,
        name: &str,
        ack_offset: i64,
        range: Option<&Int32HashRange>,
    ) -> Member {
        let target = Target::Observer {
            split_metadata: split_metadata(range, None),
        };
        self.attach(name, target, ack_offset, None)
    }

    fn attach(&self, name: &str, target: Target, ack_offset: i64, voter: Option<Voter>) -> Member {
        static MEMBERS: AtomicUsize = AtomicUsize::new(0);
        let id = MEMBERS.fetch_add(1, Ordering::Relaxed).to_string();
        let labels = [KeyValue::new("id", id.clone())];
        let gauge = new_sync_gauge(ACK_OFFSET, "", Unit::NONE, &labels);
        gauge.record(ack_offset);
        let tasks = Tasks::new(CancellationToken::new());
        let sender = ReplicationSender {
            ctx: tasks.ctx().clone(),
            shard: Rc::clone(&self.shard.inner.context),
            term: 1,
            log: self.reader.clone(),
            committed: self.committed.clone(),
            db: self.db.reader().clone(),
            member: name.to_owned(),
            metrics: SnapshotMetrics::new(target.is_observer(), NAMESPACE, SHARD, name),
            target,
            voter,
            target_shard: SHARD,
            ack_offset: Cell::new(ack_offset),
            ack_offset_gauge: gauge,
            acknowledged: Cell::default(),
        };
        tasks.spawn(sender.run());
        Member { tasks, id }
    }

    pub(super) async fn next_snapshot(&mut self) -> Vec<SnapshotChunk> {
        let mut chunks = Vec::new();
        loop {
            let event = oxia_rt::timeout(Duration::from_secs(10), self.provider.snapshot_event())
                .await
                .expect("the follower got no snapshot");
            match event {
                SnapshotEvent::Chunk(chunk) => chunks.push(chunk),
                SnapshotEvent::End => return chunks,
            }
        }
    }

    pub(super) async fn snapshot_files(&self) -> Vec<String> {
        let mut files = Vec::new();
        for n in 1..10 {
            let dir = format!("data/snapshots/shard-{SHARD}/snapshot-{n}");
            let entries = match self.fs.list(Path::new(&dir)).await {
                // No snapshot took this number
                Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => continue,
                entries => entries.unwrap(),
            };
            for entry in entries {
                files.push(format!("{dir}/{}", entry.name.display()));
            }
        }
        files
    }

    pub(super) async fn append_entries(&self, count: i64) {
        for offset in self.reader.last_offset() + 1..count {
            let entry = LogEntry {
                term: 1,
                offset,
                value: b"v".to_vec(),
                ..LogEntry::default()
            };
            append_all(&self.wal, [entry]).await;
        }
    }

    /// Appends `entry` as the first of an empty log, chained after
    /// `previous_crc`, as after a snapshot.
    pub(super) async fn append_first(&self, entry: &LogEntry, previous_crc: u32) {
        let started = self.wal.reset(entry.offset as u64, previous_crc).await;
        started.unwrap();
        append_all(&self.wal, [entry.clone()]).await;
    }

    /// Starts the log over, empty, after `commit_offset`, as a leader opens it
    /// after the entries that its database applied.
    pub(super) async fn start_after(&self, commit_offset: i64) {
        self.wal.reset(commit_offset as u64 + 1, 0).await.unwrap();
    }

    pub(super) async fn next_append(&mut self) -> Append {
        let append = oxia_rt::timeout(
            Duration::from_secs(10),
            self.provider.append("f1", self.appended),
        )
        .await
        .expect("the follower got no append");
        self.appended += 1;
        append
    }

    pub(super) async fn no_append(&mut self) {
        oxia_rt::sleep(Duration::from_millis(100)).await;
        let appends = self.provider.appends("f1");
        let unexpected = appends.get(self.appended);
        assert!(unexpected.is_none(), "unexpected append: {unexpected:?}");
    }

    pub(super) fn ack(&self, offset: i64) {
        self.provider.ack("f1", offset);
    }

    pub(super) async fn eventually(&self, condition: impl Fn() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            oxia_rt::sleep(Duration::from_millis(10)).await;
        }
        panic!("the condition never held");
    }
}

pub(super) async fn simulate(test: impl AsyncFnOnce(Env)) {
    simulate_after(&[], test).await;
}

/// As [`simulate`], with a database that applied `writes`, from the offset 0 on: its log
/// starts after them.
pub(super) async fn simulate_after(writes: &[WriteRequest], test: impl AsyncFnOnce(Env)) {
    let _logged = oxia_ds_db::tests::log_to_nowhere();
    let fs = SimFs::new();
    if !writes.is_empty() {
        let databases = databases(fs.clone(), "data");
        let key_sorting = Some(Encoder::Hierarchical);
        let mut db = databases.open(NAMESPACE, SHARD, key_sorting).await.unwrap();
        for (offset, request) in (0..).zip(writes) {
            write(&mut db, request, offset).await.unwrap();
        }
        db.close().await.unwrap();
    }
    let wal_dir = Rc::new(TempDir::new("cursor"));
    let log_config = log_config_with(&wal_dir.0, 128 * 1024);
    let provider = Rc::new(FakeReplicationProvider::default());
    provider.manual_acks.set(true);
    *provider.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
    let replication_provider = Rc::clone(&provider);
    let opened = open_files(fs.clone(), log_config, replication_provider, SHARD).await;
    let (shard, (log, db, commit)) = opened;
    let (reader, committed) = (log.clone(), commit.committed().clone());
    // Its gauges are apart from those of the quorums
    let labels = labels_for_shard("downstreams", SHARD);
    let state = Rc::new(RefCell::new(State::new(&labels, &log, commit, 1)));
    let db = Rc::new(db);
    test(Env {
        fs,
        wal: reader.wal().clone(),
        shard,
        reader,
        committed,
        state: Rc::clone(&state),
        db: Rc::clone(&db),
        provider,
        appended: 0,
    })
    .await;
    let db = Rc::into_inner(db).expect("the test has ended");
    close_files(log, db).await.unwrap();
}
