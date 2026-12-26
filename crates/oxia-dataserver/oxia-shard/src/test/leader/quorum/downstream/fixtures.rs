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
use crate::leader::quorum::downstream::{Downstream, Target, split_metadata};
use crate::leader::quorum::votes::{Votes, tests::votes};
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

use crate::rpc::tests::{FakeReplicationRpc, SnapshotEvent};
use oxia_db::Database;
use oxia_db::kvstore::tests::metric;
use oxia_db::tests::write;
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
    pub(super) provider: Rc<FakeReplicationRpc>,
    pub(super) appended: usize,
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
    ) -> Rc<Votes> {
        let mut log = self.log.borrow_mut();
        log.commit_up_to(commit_offset);
        votes(replication_factor, durable_offset, &log.quorum_commit())
    }

    pub(super) fn commit_offset(&self) -> i64 {
        self.replica.log().quorum_commit_offset()
    }

    /// Sends the entries to the follower `f1`, which holds those up to `ack_offset`.
    pub(super) fn follower(&self, votes: &Rc<Votes>, ack_offset: i64, advertise: bool) -> Member {
        self.follower_named("f1", votes, ack_offset, advertise)
    }

    pub(super) fn follower_named(
        &self,
        name: &str,
        votes: &Rc<Votes>,
        ack_offset: i64,
        advertise_commit: bool,
    ) -> Member {
        let voter = votes.voter(ack_offset);
        let target = Target::Follower {
            voter,
            advertise_commit,
        };
        self.attach(name, target, ack_offset)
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
        self.attach(name, target, ack_offset)
    }

    fn attach(&self, name: &str, target: Target, ack_offset: i64) -> Member {
        static MEMBERS: AtomicUsize = AtomicUsize::new(0);
        let id = MEMBERS.fetch_add(1, Ordering::Relaxed).to_string();
        let labels = [KeyValue::new("id", id.clone())];
        let downstream = Downstream::new(
            CancellationToken::new(),
            &self.replica,
            name.to_owned(),
            target,
            ack_offset,
            new_sync_gauge(ACK_OFFSET, "", Unit::NONE, &labels),
        );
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
