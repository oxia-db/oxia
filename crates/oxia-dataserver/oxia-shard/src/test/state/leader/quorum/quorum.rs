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

use super::*;
use crate::log::tests::log_config_with;
use crate::state::leader::quorum::FollowerHead;
use crate::state::leader::tests::{SHARD, simulate};
use crate::tests::files::{close_files, record_term};
use oxia_db::tests::CapturedLogs;
use oxia_db::tests::poll_now;
use oxia_db::{Database, INVALID_OFFSET};
use std::pin::pin;

/// Appends the entry of `value`, even one that no leader proposes, which fails to apply.
pub(crate) async fn append_value<F: Fs + 'static, R: 'static>(
    quorum: &Quorum<F, R>,
    value: Vec<u8>,
) -> Promise<Committed> {
    let value = Value::Encoded(value);
    quorum.append(value, Instant::now(), None).unwrap()
}

impl<F: Fs + 'static, R: 'static> Quorum<F, R> {
    /// How many writes it has room for.
    pub(in crate::state::leader::quorum) fn room(&self) -> usize {
        self.room.available_permits()
    }

    /// Takes the room of a write.
    pub(in crate::state::leader::quorum) fn take_room(&self) -> OwnedSemaphorePermit {
        Arc::clone(&self.room).try_acquire_owned().unwrap()
    }

    /// Has its task wait for `appended`, behind those in flight.
    pub(in crate::state::leader::quorum) fn in_flight(&self, appended: InFlight) {
        assert!(self.in_flight.send(appended).is_ok());
    }
}

/// An entry fits in a segment with the header of its record.
#[test]
fn test_max_entry_size() {
    let config = log_config_with("wal".as_ref(), 64 * 1024);
    assert_eq!(max_entry_size(&config), 64 * 1024 - 12);
}

/// The worker of a term runs by itself. A leader alone commits what its disk holds, and hands the write to
/// what applies it. A freeze refuses the writes that come after it.
#[compio::test]
async fn a_leader_alone_settles_and_commits_its_writes() {
    let _logged = CapturedLogs::new(tracing::Level::DEBUG);
    simulate(async |env| {
        let (shard, (log, mut db, commit)) = env.open_files().await;
        record_term(&mut db, 1).await;
        let head = log.reader().last_entry_id().await.unwrap();
        let ctx = CancellationToken::new();
        let (quorum, mut writes) = Quorum::new(ctx, &shard, 1, (log, commit), head, 1);
        assert_eq!((quorum.term(), quorum.shard().inner.id), (1, SHARD));
        let _written = quorum.write(Proposal::NoOp).await.unwrap();
        assert_eq!(quorum.settle().await.unwrap(), 0);
        // Whether it waits or not
        for _ in 0..2 {
            quorum.held(0).await.unwrap();
        }
        assert_eq!(quorum.committed.get(), 0);
        assert_eq!(writes.recv().await.unwrap().offset, 0);

        assert_eq!(quorum.freeze(true).await.unwrap(), 0);
        quorum.write(Proposal::NoOp).await.unwrap_err();
        assert_eq!(quorum.freeze(false).await.unwrap(), 0);
        let (log, _) = quorum.close().await;
        close_files(log, db).await.unwrap();
    })
    .await;
}

/// A follower can acknowledge an entry before the quorum knows that the disk has it, as the entries are
/// sent from the log itself. Its vote is kept, and commits the entry with the one of the disk: no other
/// entry or ack may follow.
#[compio::test]
async fn an_ack_ahead_of_the_vote_of_the_disk_commits_with_it() {
    simulate(async |env| {
        let (shard, (log, mut db, commit)) = env.open_files().await;
        record_term(&mut db, 1).await;
        let (ctx, reader) = (CancellationToken::new(), log.reader().clone());
        let head = reader.last_entry_id().await.unwrap();
        let (quorum, _writes, settling) =
            Quorum::with_worker_held_back(ctx.clone(), &shard, 1, (log, commit), head.clone(), 3);
        let follower = FollowerHead {
            name: "f1".to_owned(),
            head_entry_id: head,
            commit_offset: None,
        };
        let added = quorum.add_follower(&ctx, &follower, db.reader());
        added.await.unwrap();

        let _written = quorum.write(Proposal::NoOp).await.unwrap();
        // The follower holds it, and so does the disk, of which the quorum doesn't know yet
        let holders = || quorum.state().unwrap().votes.members_with(0);
        env.eventually(async || holders() == 1).await;
        assert_eq!(reader.durable_offset(), 0);
        assert_eq!(
            quorum.state().unwrap().votes.durable_offset(),
            INVALID_OFFSET
        );
        assert_eq!(quorum.committed.get(), INVALID_OFFSET);

        let mut settling = pin!(settling.settle_appends());
        assert!(poll_now(settling.as_mut()).is_pending());
        assert_eq!((holders(), quorum.committed.get()), (2, 0));

        quorum.ctx().cancel();
        settling.await;
        let (log, _) = quorum.close().await;
        close_files(log, db).await.unwrap();
    })
    .await;
}
