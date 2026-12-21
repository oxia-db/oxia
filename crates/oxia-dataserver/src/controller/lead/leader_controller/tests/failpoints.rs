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

//! The tests of the apply that the failpoints fail.

use std::io;
use std::rc::Rc;
use std::time::Duration;

use oxia_db::kvstore::BATCH_GET_NEW_ITER;
use oxia_failpoint as failpoint;
use oxia_wal::{self as wal, INVALID_OFFSET, READ_NEXT};

use oxia_db::tests::CapturedLogs;

use super::fixtures::{Env, Lc, simulate};
use super::requests::{read_value, write};

#[test]
fn test_leader_controller_retries_failed_apply_past_wal_retention() {
    simulate(async |env| {
        // Every entry is past the retention a millisecond after its write
        let options = wal::FactoryOptions {
            base_dir: "wal".into(),
            log: wal::Options {
                segment_size: 128 * 1024,
                sync_data: true,
            },
            trimmer: wal::TrimmerOptions {
                retention: Duration::from_millis(1),
                check_interval: Duration::from_millis(10),
            },
        };
        let env = Env {
            wal: wal::Factory::new(env.fs.clone(), env.runtime.clone(), options),
            ..env
        };
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();

        // The put of c, at offset 2, keeps failing to apply, and holds back the
        // put of d, committed after it
        let failing = Failing::enable(BATCH_GET_NEW_ITER);
        let c = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { write(&lc, "c").await }
        });
        let d = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { write(&lc, "d").await }
        });
        env.eventually(|| quorum_commit_offset(&lc) == 3).await;

        // The trimming stops at the last entry applied, b, and keeps c
        env.eventually(|| lc.wal.first_offset() > 0).await;
        assert_eq!(lc.wal.first_offset(), 1);
        assert_eq!(lc.commit_offset(), 1);

        // The storage recovers: the retries read c and d from the log
        drop(failing);
        c.await.unwrap();
        d.await.unwrap();
        assert_eq!(read_value(&lc, "c").await, Some(b"c".to_vec()));
        assert_eq!(read_value(&lc, "d").await, Some(b"d".to_vec()));

        env.eventually(|| lc.wal.first_offset() == 3).await;
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_retries_failed_apply_when_the_wal_cant_be_read() {
    simulate(async |env| {
        let logs = CapturedLogs::new(tracing::Level::INFO);
        let retries = || {
            logs.lines("Failed to apply a committed entry, retrying")
                .iter()
                .filter(|line| line.contains("failed to read wal entry"))
                .count()
        };
        let lc = env.leader(1).await;
        let unreadable = Failing::enable(READ_NEXT);
        let failing = Failing::enable(BATCH_GET_NEW_ITER);
        let written = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { write(&lc, "a").await }
        });
        env.eventually(|| retries() > 0).await;

        // The database recovers, but the retry still can't read the entry
        drop(failing);
        let failed = retries();
        env.eventually(|| retries() > failed).await;
        assert_eq!(lc.commit_offset(), INVALID_OFFSET);

        drop(unreadable);
        written.await.unwrap();
        assert_eq!(read_value(&lc, "a").await, Some(b"a".to_vec()));
        lc.close().await.unwrap();
    });
}

fn quorum_commit_offset(lc: &Lc) -> i64 {
    lc.state
        .borrow()
        .leading
        .as_ref()
        .unwrap()
        .tracker
        .commit_offset()
}

/// Fails the named failpoint with `UnexpectedEof` each time the code reaches it,
/// while it lives.
struct Failing(&'static str);

impl Failing {
    fn enable(name: &'static str) -> Self {
        failpoint::enable(name, io::ErrorKind::UnexpectedEof);
        Failing(name)
    }
}

impl Drop for Failing {
    fn drop(&mut self) {
        failpoint::disable(self.0);
    }
}
