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

//! The tests of the apply that compio-sim's failpoints fail: simulated only, as
//! a test forces a failpoint in a simulation.

use std::io;
use std::rc::Rc;
use std::time::Duration;

use crate::db::kvstore::BATCH_GET_NEW_ITER;
use crate::wal::{self, INVALID_OFFSET, READ_NEXT};

use super::fixtures::{Env, Lc, simulate};
use super::requests::{capture_logs, read_value, write};

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_leader_controller_retries_failed_apply_past_wal_retention() {
    simulate(async |env| {
        let options = wal::FactoryOptions {
            base_dir: "wal".into(),
            log: wal::Options {
                segment_size: 128 * 1024,
                sync_data: true,
            },
            trimmer: wal::TrimmerOptions {
                retention: Duration::from_secs(3600),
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

        env.runtime.sleep(Duration::from_secs(2 * 3600)).await;
        env.eventually(|| lc.wal.first_offset() > 0).await;
        assert_eq!(lc.wal.first_offset(), 1);
        assert_eq!(lc.commit_offset(), 1);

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
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_leader_controller_retries_failed_apply_when_the_wal_cant_be_read() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            let unreadable = Failing::enable(READ_NEXT);
            let failing = Failing::enable(BATCH_GET_NEW_ITER);
            let written = env.runtime.spawn({
                let lc = Rc::clone(&lc);
                async move { write(&lc, "a").await }
            });
            env.runtime.sleep(Duration::from_secs(1)).await;
            drop(failing);
            env.runtime.sleep(Duration::from_secs(1)).await;
            assert_eq!(lc.commit_offset(), INVALID_OFFSET);

            drop(unreadable);
            written.await.unwrap();
            assert_eq!(read_value(&lc, "a").await, Some(b"a".to_vec()));
            lc.close().await.unwrap();
        });
    });
    assert!(
        logs.iter().any(
            |line| line.contains("Failed to apply a committed entry, retrying")
                && line.contains("failed to read wal entry")
        ),
        "{logs:#?}"
    );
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
/// while it lives: a simulated test only, as compio-sim forces its failpoints.
pub(super) struct Failing(&'static str);

impl Failing {
    pub(super) fn enable(name: &'static str) -> Self {
        compio_sim::buggify::force_value(name, io::ErrorKind::UnexpectedEof);
        compio_sim::buggify::force(name);
        Failing(name)
    }
}

impl Drop for Failing {
    fn drop(&mut self) {
        compio_sim::buggify::disable(self.0);
    }
}
