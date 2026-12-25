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

use crate::shard::Storage;
use crate::shard::director::Shared;
use crate::shard::quorum::Votes;
use crate::shard::replica::{Downstream, Replica, Target, split_metadata};
use crate::sm::StateMachine;
use crate::wal::ShardLog;
use crate::wal::tests::{TempDir, append_all, wal_buffer, wal_options_with};
use fanwal::Log;
use oxia_async::CancellationToken;
use oxia_metrics::{KeyValue, Unit, new_sync_gauge};
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::Append;
use oxia_proto::replication::LogEntry;
use oxia_rt::Runtime;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};

use std::time::Duration;

use std::path::Path;

use oxia_key::compare::Encoder;
use oxia_proto::replication::SnapshotChunk;
use roble::Fs;
use roble::sim::SimFs;

use crate::rpc::rpc_provider::tests::{FakeReplicationRpc, SnapshotEvent};
use oxia_db::kvstore::tests::metric;
use oxia_db::kvstore::{self, StoreEnv};

pub(super) const NAMESPACE: &str = "default";

pub(super) const SHARD: i64 = 2;

pub(super) struct Env {
    pub(super) runtime: Runtime,
    pub(super) fs: SimFs,
    /// What a leader of term 1 has, whose log and commit offset the test moves by hand.
    pub(super) storage: Storage<SimFs, FakeReplicationRpc>,
    pub(super) wal: Log,
    pub(super) db: StateMachine<SimFs>,
    pub(super) provider: Rc<FakeReplicationRpc>,
    pub(super) appended: usize,
}

/// A member that the leader sends the entries to, and what it acknowledged.
pub(super) struct Member {
    downstream: Replica,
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
        let watches = &self.storage.watches;
        watches.set_commit(commit_offset);
        crate::shard::quorum::tests::votes(replication_factor, durable_offset, watches)
    }

    pub(super) fn commit_offset(&self) -> i64 {
        self.storage.watches.commit_offset()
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
            self.storage.clone(),
            name.to_owned(),
            target,
            ack_offset,
            new_sync_gauge(ACK_OFFSET, "", Unit::NONE, &labels),
        );
        Member {
            downstream: Replica::Downstream(downstream),
            id,
        }
    }

    pub(super) async fn next_snapshot(&mut self) -> Vec<SnapshotChunk> {
        let mut chunks = Vec::new();
        loop {
            let event = self
                .runtime
                .timeout(Duration::from_secs(10), self.provider.snapshot_event())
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
        for offset in self.wal.last_offset() + 1..count {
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
        let started = self.wal.start_at(entry.offset, previous_crc).await;
        started.unwrap();
        append_all(&self.wal, [entry.clone()]).await;
    }

    /// Starts the log over, empty, after `commit_offset`, as a leader opens it
    /// after the entries that its database applied.
    pub(super) async fn start_after(&self, commit_offset: i64) {
        self.wal.start_at(commit_offset + 1, 0).await.unwrap();
    }

    pub(super) async fn next_append(&mut self) -> Append {
        let append = self
            .runtime
            .timeout(
                Duration::from_secs(10),
                self.provider.append("f1", self.appended),
            )
            .await
            .expect("the follower got no append");
        self.appended += 1;
        append
    }

    pub(super) async fn no_append(&mut self) {
        self.runtime.sleep(Duration::from_millis(100)).await;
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
            self.runtime.sleep(Duration::from_millis(10)).await;
        }
        panic!("the condition never held");
    }
}

pub(super) fn simulate(test: impl AsyncFn(Env) + Sync) {
    let test = &test;
    oxia_db::tests::logged_test(|runtime| with_env(runtime, test));
}

async fn with_env(runtime: Runtime, test: &impl AsyncFn(Env)) {
    let fs = SimFs::new();
    let wal_dir = Rc::new(TempDir::new("cursor"));
    let wal_options = wal_options_with(&wal_dir.0, 128 * 1024);
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: "data".into(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    );
    let provider = Rc::new(FakeReplicationRpc::default());
    provider.manual_acks.set(true);
    *provider.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
    let shared = Shared::new(
        runtime.clone(),
        Rc::new(kv_factory),
        wal_options,
        wal_buffer(),
        Rc::clone(&provider),
    );
    let env = shared.shard_env(NAMESPACE, SHARD, CancellationToken::new());
    let opened = Storage::open(Rc::new(env), Some(Encoder::Hierarchical)).await;
    let mut storage = opened.unwrap();
    storage.term = 1;
    test(Env {
        runtime: runtime.clone(),
        fs,
        wal: storage.log.clone(),
        db: storage.sm.clone(),
        storage: storage.clone(),
        provider,
        appended: 0,
    })
    .await;
    storage.close().await.unwrap();
}
