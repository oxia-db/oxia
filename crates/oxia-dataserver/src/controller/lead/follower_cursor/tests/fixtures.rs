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
use crate::controller::lead::follower_cursor::follower_cursor::HOLD_BACK_COMMIT_ADVERTISEMENT;

use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use crate::db::Db;
use crate::wal::INVALID_OFFSET;
use crate::wal::Wal;
use crate::wal::{self, CommitOffsetProvider};
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::Append;
use oxia_proto::replication::LogEntry;
use oxia_runtime::Runtime;
use std::rc::Rc;

use std::time::Duration;

use std::path::Path;

use oxia_common::compare::Encoder;
use oxia_common::failpoint;
use oxia_proto::replication::SnapshotChunk;
use oxia_runtime::Simulation;
use roble::Fs;
use roble::sim::SimFs;

use crate::db::kvstore::{self, StoreEnv};
use crate::rpc::rpc_provider::tests::{FakeReplicationRpc, SnapshotEvent};

pub(super) const NAMESPACE: &str = "default";

pub(super) const SHARD: i64 = 2;

pub(super) struct Env {
    pub(super) runtime: Runtime,
    pub(super) fs: SimFs,
    pub(super) wal_factory: Rc<wal::Factory<SimFs>>,
    pub(super) wal: Rc<Wal<SimFs>>,
    pub(super) db: Rc<Db<SimFs>>,
    pub(super) provider: Rc<FakeReplicationRpc>,
    pub(super) appended: usize,
}

impl Env {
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
            Rc::clone(&self.wal),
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
            Rc::clone(&self.wal),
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
            self.wal.append(&entry).await.unwrap();
        }
    }

    pub(super) async fn reopen_wal(&mut self) {
        self.wal.close().await.unwrap();
        self.wal = self
            .wal_factory
            .new_wal(NAMESPACE, SHARD, NoProvider)
            .await
            .unwrap();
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

pub(super) struct NoProvider;

impl CommitOffsetProvider for NoProvider {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

pub(super) fn simulate(test: impl AsyncFnOnce(Env)) {
    let simulation = Simulation::new(1);
    let runtime = simulation.runtime();
    let fs = SimFs::new();
    let factory = Rc::new(wal::Factory::new(
        fs.clone(),
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: "wal".into(),
            log: wal::Options {
                segment_size: 128 * 1024,
                sync_data: true,
            },
            ..wal::FactoryOptions::default()
        },
    ));
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: "data".into(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    );
    crate::tests::logged(|| {
        simulation.block_on(async {
            let wal = factory.new_wal(NAMESPACE, SHARD, NoProvider).await.unwrap();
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
                wal_factory: Rc::clone(&factory),
                wal: Rc::clone(&wal),
                db: Rc::clone(&db),
                provider,
                appended: 0,
            })
            .await;
            wal.close().await.unwrap();
            Rc::into_inner(db).unwrap().close().await.unwrap();
        })
    });
}

pub(super) struct HoldBack;

impl HoldBack {
    pub(super) fn enable(delay: Duration) -> Self {
        failpoint::enable(HOLD_BACK_COMMIT_ADVERTISEMENT, delay);
        HoldBack
    }
}

impl Drop for HoldBack {
    fn drop(&mut self) {
        failpoint::disable(HOLD_BACK_COMMIT_ADVERTISEMENT);
    }
}
