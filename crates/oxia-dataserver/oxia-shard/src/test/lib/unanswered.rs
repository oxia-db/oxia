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

//! The tests of what becomes of a write that the shard took and can't answer, as a task of the leader
//! panics, and of an election that fails after its own entries.

use std::pin::pin;
use std::task::Context;
use std::time::Duration;

use oxia_db::kvstore::tests::{FaultFs, Op, TempDir};
use oxia_db::tests::{poll_now, put, puts};
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::director::tests::{NAMESPACE, new_director};
use crate::error::ShardError;
use crate::replication::{GrpcReplicationProvider, ReplicationProvider};
use crate::state::leader::tests::{become_leader_request, panicking_waker, simulate};
use crate::{Leadership, Promise, Role, Shard, ShardControl, ShardDirector, ShardWriter};

/// The task that applies panics in the middle of an entry: its write fails, and so do the one behind it
/// and one that the shard takes later, as it still leads. The clients can try again: the entries are in
/// the log.
#[compio::test]
async fn the_writes_fail_as_the_task_that_applies_them_panics() {
    on_disk("apply-panics", async |sd, fs| {
        lead(&sd, 2, 1).await.unwrap();
        let applied = sd.applied_offset().await;
        // The first that it applies reads the record that it replaces
        fs.fail_when(|op, _| op == Op::Read && panic!("the read of a record"));
        let in_hand = write(&sd, "k100").await;
        let behind = write(&sd, "b").await;
        assert_not_applied(in_hand, applied + 1).await;
        assert_not_applied(behind, applied + 2).await;
        fs.heal();
        assert_not_applied(write(&sd, "c").await, applied + 3).await;
        assert_eq!(sd.applied_offset().await, applied);

        assert_eq!(sd.get_status().await.unwrap().role, Role::Leader);
        let err = sd.close().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

/// The task that waits for the disk panics: the writes in flight fail, and so does one that the shard
/// takes later. One that is durable waits for a majority, and fails once the term ends.
#[compio::test]
async fn the_writes_fail_as_the_task_that_settles_them_panics() {
    on_disk("settle-panics", async |sd, _| {
        // No other member holds its entries
        lead(&sd, 2, 2).await.unwrap();
        let head = async || sd.get_status().await.unwrap().head_offset;
        let last = head().await;
        let mut durable = write(&sd, "a").await;
        for _ in 0..1000 {
            if head().await > last {
                break;
            }
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(head().await, last + 1);

        // The task tells the client that the append failed
        sd.close_log().await;
        let mut failed = pin!(write(&sd, "b").await);
        let waker = panicking_waker();
        let polled = failed.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(polled.is_pending());
        let in_flight = write(&sd, "c").await;
        // All three are at the same offset, which a log that fails an append gives again
        assert_not_applied(in_flight, last + 2).await;
        assert_not_applied(write(&sd, "d").await, last + 2).await;

        assert!(poll_now(pin!(&mut durable)).is_pending());
        let err = sd.new_term(NAMESPACE, Some(3), None).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        assert_not_applied(durable, last + 1).await;
        let _ = sd.close().await;
    })
    .await;
}

/// An election fails with the error of the log, which drops its own entry: the no-op that commits the
/// entry of the term before, or the one that enables the features. The shard is fenced again.
#[compio::test]
async fn an_election_fails_with_the_error_of_its_own_entry() {
    for is_committed in [false, true] {
        simulate(async |env| {
            let sd = env.shard();
            sd.new_term(NAMESPACE, Some(1), None).await.unwrap();
            let replication_factor = if is_committed { 1 } else { 2 };
            lead(&sd, 1, replication_factor).await.unwrap();
            let written = write(&sd, "a").await;
            if is_committed {
                written.await.unwrap();
            }
            sd.new_term(NAMESPACE, Some(2), None).await.unwrap();

            let wal = sd.wal().await;
            // It has read its last entry by the time that it has the follower truncate its log
            env.replication_provider.block_truncate.set(true);
            let leadership = Leadership {
                features_supported: vec![Feature::FEATURE_DB_CHECKSUM.into()],
                ..become_leader_request(2, 2, &[("f1", 1, 9)])
            };
            let mut electing = pin!(sd.become_leader(NAMESPACE, leadership));
            let truncates = &env.replication_provider.truncates;
            while truncates.borrow().is_empty() {
                assert!(poll_now(electing.as_mut()).is_pending());
                oxia_rt::yield_now().await;
            }
            wal.close().await.unwrap();
            env.replication_provider.answer_truncates();
            let err = electing.await.unwrap_err();
            assert!(
                matches!(err, ShardError::LogFailed(fanwal::Error::Closed)),
                "{err}"
            );
            assert_eq!(Status::from(err).code(), Code::Unknown);
            assert_fenced(&sd, 2).await;
            let _ = sd.close().await;
        })
        .await;
    }
}

/// An election fails with the error of an entry that doesn't apply, after its no-op committed it. The
/// next one, of the same term, applies both.
#[compio::test]
async fn an_election_that_fails_to_apply_can_be_made_again() {
    on_disk("election-applies", async |sd, fs| {
        leave_uncommitted(&sd, "k100").await;
        let applied = sd.applied_offset().await;
        sd.new_term(NAMESPACE, Some(3), None).await.unwrap();
        fs.fail_when(|op, _| op == Op::Read);
        let err = lead(&sd, 3, 1).await.unwrap_err();
        assert!(matches!(err, ShardError::DatabaseFailed(_)), "{err}");
        assert_eq!(Status::from(err).code(), Code::Unknown);
        assert_fenced(&sd, 3).await;
        assert_eq!(sd.applied_offset().await, applied);

        fs.heal();
        lead(&sd, 3, 1).await.unwrap();
        assert_eq!(sd.value_of(b"k100").await, Some(b"new".to_vec()));
        sd.close().await.unwrap();
    })
    .await;
}

type Sd = Shard<FaultFs, GrpcReplicationProvider>;

/// Runs `test` on a shard that is fenced in term 2. Its database has the records `k000` to
/// `k199`, and none of them in memory: a write to one reads it from the disk.
async fn on_disk(name: &str, test: impl AsyncFnOnce(Sd, FaultFs)) {
    let dir = TempDir::new(name);
    let _logged = oxia_db::tests::log_to_nowhere();
    let fs = FaultFs::default();
    let director = || new_director(fs.clone(), &dir.0, &dir.0.join("wal"));
    let first = director();
    let sd = first.get_or_create(1).unwrap();
    sd.new_term(NAMESPACE, Some(1), None).await.unwrap();
    lead(&sd, 1, 1).await.unwrap();
    let value = "v".repeat(1024);
    for i in 0..200 {
        let record = put(format!("k{i:03}"), &value);
        sd.write_and_wait(puts(vec![record])).await.unwrap();
    }
    sd.close().await.unwrap();
    let director = director();
    let sd = director.get_or_create(1).unwrap();
    sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
    test(sd, fs.clone()).await;
}

/// Has `sd`, which is fenced in `term`, lead it in an ensemble of `replication_factor`, without a
/// follower.
async fn lead<F: Fs + 'static, R: ReplicationProvider + 'static>(
    sd: &Shard<F, R>,
    term: i64,
    replication_factor: u32,
) -> Result<(), ShardError> {
    let leadership = Leadership {
        term,
        replication_factor,
        ..Leadership::default()
    };
    sd.become_leader(NAMESPACE, leadership).await
}

/// Leaves a write of `key` in the log of `sd`, of term 2, whose leader has no majority.
async fn leave_uncommitted(sd: &Sd, key: &str) {
    lead(sd, 2, 2).await.unwrap();
    drop(write(sd, key).await);
}

/// The promise of a write of `key`, which `sd` takes.
async fn write<F: Fs + 'static, R: ReplicationProvider + 'static>(
    sd: &Shard<F, R>,
    key: &str,
) -> Promise<WriteResponse> {
    sd.write(puts(vec![put(key, "new")])).await.unwrap()
}

/// Checks that `written` fails as the entry at `offset` wasn't applied, soon.
async fn assert_not_applied(written: Promise<WriteResponse>, offset: i64) {
    let ended = oxia_rt::timeout(Duration::from_secs(10), written).await;
    let err = ended.expect("the client waits for ever").unwrap_err();
    assert!(
        matches!(err, ShardError::EntryNotApplied { offset: o } if o == offset),
        "{err:?}, not {offset}"
    );
    let status = Status::from(err);
    let unavailable = Some(ProtocolError::ResourceUnavailable);
    assert_eq!(ProtocolError::from_status(&status), unavailable);
}

/// Checks that `sd` is fenced in `term`, and takes no write.
async fn assert_fenced<F: Fs + 'static, R: ReplicationProvider + 'static>(
    sd: &Shard<F, R>,
    term: i64,
) {
    let status = sd.get_status().await.unwrap();
    assert_eq!((status.role, status.term), (Role::Fenced, term));
    let err = sd.write(puts(vec![put("x", "x")])).await.unwrap_err();
    let role = Role::Fenced;
    assert!(
        matches!(err, ShardError::NotLeader { role: r } if r == role),
        "{err}"
    );
}
