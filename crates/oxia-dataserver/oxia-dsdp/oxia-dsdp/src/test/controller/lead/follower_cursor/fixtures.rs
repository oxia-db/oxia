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

use crate::controller::lead::follower_cursor::follower_cursor::FollowerCursor;
use crate::wal::ShardLog;

use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use crate::wal::INVALID_OFFSET;
use crate::wal::tests::{TempDir, append_all, open_watched, wal_options_with};
use crate::wal::{LogStart, WalOptions};
use fanwal::Log;
use oxia_db::Db;
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::Append;
use oxia_proto::replication::LogEntry;
use oxia_rt::Runtime;
use std::rc::Rc;

use std::time::Duration;

use std::path::Path;

use oxia_key::compare::Encoder;
use oxia_proto::replication::SnapshotChunk;
use roble::Fs;
use roble::sim::SimFs;

use crate::rpc::rpc_provider::tests::{FakeReplicationRpc, SnapshotEvent};
use oxia_db::kvstore::{self, StoreEnv};

pub(super) const NAMESPACE: &str = "default";

pub(super) const SHARD: i64 = 2;

pub(super) struct Env {
    pub(super) runtime: Runtime,
    pub(super) fs: SimFs,
    pub(super) wal_options: WalOptions,
    pub(super) wal: Log,
    /// The directory of the log, removed with the environment.
    pub(super) _wal_dir: Rc<TempDir>,
    pub(super) db: Rc<Db<SimFs>>,
    pub(super) provider: Rc<FakeReplicationRpc>,
    pub(super) appended: usize,
}

impl Env {
    /// A cursor of the leader's log, which a follower cursor rewinds.
    pub(super) fn reader(&self) -> fanwal::Cursor {
        self.wal.cursor(self.wal.first_offset()).unwrap()
    }

    pub(super) fn cursor(
        &self,
        tracker: &Rc<QuorumAckTracker>,
        ack_offset: i64,
        advertise: bool,
    ) -> FollowerCursor {
        FollowerCursor::new(
            &self.runtime,
            "f1",
            1,
            NAMESPACE,
            SHARD,
            Rc::clone(&self.provider),
            tracker,
            self.reader(),
            Rc::clone(&self.db),
            ack_offset,
            advertise,
        )
        .unwrap()
    }

    pub(super) fn observer(
        &self,
        tracker: &Rc<QuorumAckTracker>,
        ack_offset: i64,
    ) -> FollowerCursor {
        let range = Int32HashRange {
            min_hash_inclusive: 0,
            max_hash_inclusive: 100,
            ..Int32HashRange::default()
        };
        FollowerCursor::new_observer(
            &self.runtime,
            "f1",
            1,
            NAMESPACE,
            SHARD,
            Rc::clone(&self.provider),
            tracker,
            self.reader(),
            Rc::clone(&self.db),
            ack_offset,
            Some(&range),
            None,
        )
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
    pub(super) async fn append_first(&mut self, entry: &LogEntry, previous_crc: u32) {
        self.wal.clone().delete().await.unwrap();
        let start = LogStart {
            commit_offset: entry.offset - 1,
            next_offset: entry.offset,
            previous_crc: Some(previous_crc),
        };
        let opened = open_watched(&self.wal_options, NAMESPACE, SHARD, start);
        self.wal = opened.await.unwrap().0;
        append_all(&self.wal, [entry.clone()]).await;
    }

    /// Starts the log over, empty, after `commit_offset`, as a leader opens it
    /// after the entries that its database applied.
    pub(super) async fn start_after(&mut self, commit_offset: i64) {
        self.wal.clone().delete().await.unwrap();
        let start = LogStart::after(commit_offset);
        let opened = open_watched(&self.wal_options, NAMESPACE, SHARD, start);
        self.wal = opened.await.unwrap().0;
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
    let factory = wal_options_with(&wal_dir.0, 128 * 1024);
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: "data".into(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    );
    let wal = open_wal(&factory).await;
    let db = Db::open(&kv_factory, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
        .await
        .unwrap();
    let db = Rc::new(db);
    let provider = Rc::new(FakeReplicationRpc::default());
    provider.manual_acks.set(true);
    *provider.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
    test(Env {
        runtime: runtime.clone(),
        fs,
        wal_options: factory.clone(),
        wal: wal.clone(),
        _wal_dir: wal_dir,
        db: Rc::clone(&db),
        provider,
        appended: 0,
    })
    .await;
    // A test may have closed it, to open it again
    let _ = wal.close().await;
    Rc::into_inner(db).unwrap().close().await.unwrap();
}

/// Opens the log of the shard, which starts at 0.
pub(super) async fn open_wal(factory: &WalOptions) -> Log {
    let start = LogStart::after(INVALID_OFFSET);
    let opened = open_watched(factory, NAMESPACE, SHARD, start);
    opened.await.unwrap().0
}
