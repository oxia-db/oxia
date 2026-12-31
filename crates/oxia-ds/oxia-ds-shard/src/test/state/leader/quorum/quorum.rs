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

use crate::transport::ReplicationProvider;
use std::pin::pin;

use buffa::MessageView;
use oxia_ds_db::tests::{poll_now, put, puts};
use oxia_ds_db::{Database, INVALID_OFFSET};
use oxia_proto::proto::{ControlRequest, RecordChecksumRequest};
use oxia_proto::replication::LogEntryView;

use super::*;
use crate::log::tests::{entry_at, log_config_with};
use crate::state::leader::quorum::FollowerHead;
use crate::state::leader::tests::{SHARD, simulate};
use crate::tests::files::{close_files, record_term};

/// Appends the entry of `value`, even one that no leader proposes, which fails to apply.
pub(crate) async fn append_value<F: Fs + 'static, R: ReplicationProvider + 'static>(
    quorum: &Quorum<F, R>,
    value: Vec<u8>,
) -> Promise<Committed> {
    let value = Value::Encoded(value);
    quorum.append(value, Instant::now(), None).unwrap()
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Quorum<F, R> {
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

/// Checks that the entry of the proposal of `request` has the next offset of the log, the term
/// of the leader and a timestamp.
async fn check_new_proposal(request: impl Fn() -> Proposal + Sync) {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let quorum = lc.quorum().await;
        for _ in 0..2 {
            let offset = quorum.log.next_offset();
            let written = quorum.write(request()).await.unwrap();
            assert_eq!(written.await.unwrap().offset, offset);

            let read = entry_at(quorum.log.wal(), offset).await;
            let entry = LogEntryView::decode_view(&read).unwrap();
            assert_eq!((entry.term, entry.offset), (1, offset));
            assert_ne!(entry.timestamp, 0);
            assert_eq!(entry.value, request().into_value().at(SHARD, offset));
        }
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_new_write_proposal() {
    check_new_proposal(|| Proposal::Write(puts(vec![put("a", "v")]))).await;
}

#[compio::test]
async fn test_new_control_proposal() {
    check_new_proposal(|| {
        Proposal::Control(ControlRequest {
            value: RecordChecksumRequest::default().into(),
            ..ControlRequest::default()
        })
    })
    .await;
}

/// An entry fits in a segment with the header of its record.
#[test]
fn test_max_entry_size() {
    let config = log_config_with("wal".as_ref(), 64 * 1024);
    assert_eq!(max_entry_size(&config), 64 * 1024 - 12);
}

/// A follower can acknowledge an entry before the quorum knows that the disk has it, as the entries are
/// sent from the log itself. Its vote is kept, and commits the entry with the one of the disk: no other
/// entry or ack may follow.
#[compio::test]
async fn an_ack_ahead_of_the_vote_of_the_disk_commits_with_it() {
    simulate(async |env| {
        let (shard, (log, mut db, commit)) = env.open_files().await;
        record_term(&mut db, 1).await;
        let (ctx, reader) = (CancellationToken::new(), log.clone());
        let head = reader.last_entry_id().await.unwrap();
        let (quorum, _writes, settling) = Quorum::with_worker_held_back(
            ctx.clone(),
            &shard.inner.context,
            1,
            &log,
            commit,
            head.clone(),
            3,
        );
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
        quorum.close().await.unwrap();
        close_files(log, db).await.unwrap();
    })
    .await;
}
