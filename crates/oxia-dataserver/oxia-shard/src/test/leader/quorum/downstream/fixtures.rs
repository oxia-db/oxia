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

use crate::files::Files;
use crate::files::tests::open_files;
use crate::leader::quorum::downstream::{Downstream, Joining, Target, split_metadata};
use crate::leader::quorum::votes::{Ack, Voter, Votes};
use crate::log::Log;
use crate::log::tests::{TempDir, append_all, databases, log_config_with};
use crate::replica::Replica;
use fanwal::Log as Wal;
use oxia_async::CancellationToken;
use oxia_metrics::{KeyValue, Unit, new_sync_gauge};
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::Append;
use oxia_proto::replication::LogEntry;
use oxia_rt::Runtime;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};

use std::time::Duration;

use std::path::Path;

use oxia_proto::replication::SnapshotChunk;
use roble::Fs;
use roble::sim::SimFs;
use tokio::sync::mpsc;

use crate::rpc::tests::{FakeReplicationRpc, SnapshotEvent};
use oxia_db::kvstore::tests::metric;
use oxia_db::tests::write;
use oxia_db::{Database, INVALID_OFFSET};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::WriteRequest;

pub(super) use crate::log::tests::NAMESPACE;

pub(super) const SHARD: i64 = 2;

pub(super) struct Env {
    pub(super) fs: SimFs,
    /// The copy of a leader of term 1.
    pub(super) replica: Rc<Replica<SimFs, FakeReplicationRpc>>,
    /// Its log, whose entries and quorum commit offset the test moves by hand.
    log: Rc<RefCell<Log>>,
    pub(super) wal: Wal,
    votes: RefCell<Option<Rc<Counted>>>,
    pub(super) provider: Rc<FakeReplicationRpc>,
    pub(super) appended: usize,
}

/// The votes of the leader's term, which the test counts rather than the loop of a quorum: it takes
/// the acks, and commits what a majority holds, whenever the test looks at them.
pub(super) struct Counted {
    votes: RefCell<Votes>,
    to_count: mpsc::UnboundedSender<Ack>,
    acks: RefCell<mpsc::UnboundedReceiver<Ack>>,
    log: Rc<RefCell<Log>>,
}

impl Counted {
    /// The leader made the entries up to `offset` durable.
    pub(super) fn lead(&self, offset: i64) {
        self.votes.borrow_mut().durable(offset);
        self.count();
    }

    /// The vote of a follower that holds the entries up to `ack_offset`.
    fn join(&self, ack_offset: i64) -> Voter {
        let slot = self.votes.borrow_mut().join(ack_offset).unwrap();
        self.count();
        Voter::new(slot, self.to_count.clone())
    }

    /// The vote of a follower that holds the entries up to `ack_offset`, for the test to cast.
    pub(super) fn voter(self: &Rc<Self>, ack_offset: i64) -> ByHand {
        let (votes, voter) = (Rc::clone(self), self.join(ack_offset));
        ByHand { votes, voter }
    }

    /// How many members hold the entry at `offset`, the leader with them.
    pub(super) fn members_with(&self, offset: i64) -> usize {
        self.count();
        self.votes.borrow().members_with(offset)
    }

    fn count(&self) {
        let mut votes = self.votes.borrow_mut();
        while let Ok(ack) = self.acks.borrow_mut().try_recv() {
            votes.take(&ack);
        }
        if let Some(offset) = votes.committed() {
            self.log.borrow_mut().commit_up_to(offset);
        }
    }
}

/// The vote of a follower that gets no entry, which the test casts.
pub(super) struct ByHand {
    votes: Rc<Counted>,
    voter: Voter,
}

impl ByHand {
    pub(super) fn ack(&self, offset: i64) {
        self.voter.ack(offset);
        self.votes.count();
    }
}

/// A member that the leader sends the entries to, and what it acknowledged.
pub(super) struct Member {
    downstream: Downstream,
    id: String,
}

const ACK_OFFSET: &str = "test_downstream_ack_offset_count";

impl Member {
    pub(super) fn ack_offset(&self) -> i64 {
        let ack_offset = metric(ACK_OFFSET, &[&format!("id=\"{}\"", self.id)]);
        ack_offset.expect("the member is attached") as i64
    }

    pub(super) async fn close(self) {
        self.downstream.close().await;
    }

    /// Closes it, and tells whether its gauge is still there.
    pub(super) async fn close_and_look(self) -> bool {
        self.downstream.close().await;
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
    ) -> Rc<Counted> {
        self.log.borrow_mut().commit_up_to(commit_offset);
        let (to_count, acks) = mpsc::unbounded_channel();
        let votes = Rc::new(Counted {
            votes: RefCell::new(Votes::new(replication_factor, durable_offset)),
            to_count,
            acks: RefCell::new(acks),
            log: Rc::clone(&self.log),
        });
        self.votes.replace(Some(Rc::clone(&votes)));
        votes
    }

    pub(super) fn commit_offset(&self) -> i64 {
        if let Some(votes) = &*self.votes.borrow() {
            votes.count();
        }
        self.replica.log().quorum_commit_offset()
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
        self.attach(name, target, ack_offset, Some(votes.join(ack_offset)))
    }

    /// Sends the entries to the follower `f1`, which needs a snapshot before them.
    pub(super) fn follower_needing_snapshot(&self, votes: &Counted) -> Member {
        let target = Target::Follower {
            advertise_commit: false,
            needs_snapshot: true,
        };
        let voter = votes.join(INVALID_OFFSET);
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
            shard: SHARD,
            split_metadata: split_metadata(range, None),
        };
        self.attach(name, target, ack_offset, None)
    }

    fn attach(&self, name: &str, target: Target, ack_offset: i64, voter: Option<Voter>) -> Member {
        static MEMBERS: AtomicUsize = AtomicUsize::new(0);
        let id = MEMBERS.fetch_add(1, Ordering::Relaxed).to_string();
        let labels = [KeyValue::new("id", id.clone())];
        let joining = Joining::new(
            CancellationToken::new(),
            &self.replica,
            name.to_owned(),
            target,
            ack_offset,
            new_sync_gauge(ACK_OFFSET, "", Unit::NONE, &labels),
        );
        let downstream = joining.start(voter);
        Member { downstream, id }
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
            for entry in self.fs.list(Path::new(&dir)).await.unwrap() {
                files.push(format!("{dir}/{}", entry.name.display()));
            }
        }
        files
    }

    pub(super) async fn append_entries(&self, count: i64) {
        for offset in self.replica.log().last_offset() + 1..count {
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

pub(super) fn simulate(test: impl AsyncFn(Env) + Sync) {
    simulate_after(&[], test);
}

/// As [`simulate`], on a replica whose database applied `writes`, from the offset 0 on: its log
/// starts after them.
pub(super) fn simulate_after(writes: &[WriteRequest], test: impl AsyncFn(Env) + Sync) {
    let test = &test;
    oxia_db::tests::logged_test(|runtime| with_env(runtime, writes, test));
}

async fn with_env(runtime: Runtime, writes: &[WriteRequest], test: &impl AsyncFn(Env)) {
    let fs = SimFs::new();
    if !writes.is_empty() {
        let databases = databases(fs.clone(), runtime.clone(), "data");
        let key_sorting = Some(Encoder::Hierarchical);
        let mut db = databases.open(NAMESPACE, SHARD, key_sorting).await.unwrap();
        for (offset, request) in (0..).zip(writes) {
            write(&mut db, request, offset).await.unwrap();
        }
        db.close().await.unwrap();
    }
    let wal_dir = Rc::new(TempDir::new("cursor"));
    let log_config = log_config_with(&wal_dir.0, 128 * 1024);
    let provider = Rc::new(FakeReplicationRpc::default());
    provider.manual_acks.set(true);
    *provider.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
    let rpc = Rc::clone(&provider);
    let opened = open_files(runtime, fs.clone(), log_config, rpc, SHARD).await;
    let Files { log, replica } = opened;
    let (log, replica) = (Rc::new(RefCell::new(log)), Rc::new(replica));
    test(Env {
        fs,
        wal: replica.log().wal().clone(),
        log: Rc::clone(&log),
        votes: RefCell::default(),
        replica: Rc::clone(&replica),
        provider,
        appended: 0,
    })
    .await;
    let log = Rc::into_inner(log)
        .expect("the test has ended")
        .into_inner();
    let replica = Rc::into_inner(replica).expect("the test has ended");
    Files { log, replica }.close().await.unwrap();
}
