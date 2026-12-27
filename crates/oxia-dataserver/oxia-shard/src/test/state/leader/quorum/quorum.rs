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
use crate::state::leader::tests::{SHARD, simulate};
use crate::tests::files::{close_files, record_term};
use oxia_db::tests::CapturedLogs;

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
