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

use std::pin::pin;

use buffa::MessageView;
use oxia_db::tests::{poll_now, put, puts};
use oxia_proto::proto::{ControlRequest, RecordChecksumRequest};
use oxia_proto::replication::LogEntryView;

use super::*;
use crate::Shard;
use crate::files::Files;
use crate::leader::tests::{SHARD, simulate};
use crate::log::tests::{entry_at, log_config_with};

/// Appends the entry of `value`, even one that no leader proposes, which fails to apply.
pub(crate) fn append_value<F: Fs + 'static, R: 'static>(
    quorum: &Quorum<F, R>,
    value: Vec<u8>,
) -> Promise<Committed> {
    quorum.append(Value::Encoded(value)).unwrap()
}

/// Checks that the entry of the proposal of `request` has the next offset of the log, the term
/// of the leader and a timestamp.
fn check_new_proposal(request: impl Fn() -> Proposal + Sync) {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let quorum = lc.quorum().await;
        for _ in 0..2 {
            let offset = quorum.reader.next_offset();
            let written = quorum.write(request()).await.unwrap();
            assert_eq!(written.await.unwrap().offset, offset);

            let read = entry_at(quorum.reader.wal(), offset).await;
            let entry = LogEntryView::decode_view(&read).unwrap();
            assert_eq!((entry.term, entry.offset), (1, offset));
            assert_ne!(entry.timestamp, 0);
            assert_eq!(entry.value, request().into_value().at(SHARD, offset));
        }
        lc.close().await.unwrap();
    });
}

#[test]
fn test_new_write_proposal() {
    check_new_proposal(|| Proposal::Write(puts(vec![put("a", "v")])));
}

#[test]
fn test_new_control_proposal() {
    check_new_proposal(|| {
        Proposal::Control(ControlRequest {
            value: RecordChecksumRequest::default().into(),
            ..ControlRequest::default()
        })
    });
}

/// The log drops the entries in flight after the one that fails, and takes the next one at
/// the same offset: only the first says why.
#[test]
fn the_entries_after_one_that_fails_are_rewound() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let quorum = lc.quorum().await;
        let fail = |offset| {
            // The log refuses any entry but the next one
            let append = quorum.reader.wal().append(1000, b"entry");
            let (resolver, committed) = promise();
            let answer = Answer::new(offset, Instant::now(), resolver);
            let _ = quorum.appended.send(Appended::Entry { append, answer });
            Promise::new(committed)
        };
        for round in 0..2 {
            let failed = [fail(0), fail(1), fail(2)];
            for (offset, failed) in failed.into_iter().enumerate() {
                let error = failed.await.unwrap_err();
                let rewound = matches!(error, ShardError::Rewound);
                assert_eq!(rewound, offset > 0, "{round}: {error}");
            }
        }
        lc.write_and_wait(puts(vec![put("a", "v")])).await.unwrap();
        lc.close().await.unwrap();
    });
}

/// A quorum that ends takes no proposal any more, while it waits for those in flight: the log that
/// it gives back holds these, and nothing comes after them.
#[test]
fn a_quorum_that_ends_takes_no_more_proposals() {
    simulate(async |env| {
        let Files { log, replica } = env.open_files().await;
        let (ctx, head) = (CancellationToken::new(), EntryId::default());
        let (quorum, answers) = Quorum::new(ctx, &replica, log, head, 1);
        let in_flight = quorum.write(Proposal::NoOp).await.unwrap();
        let log = {
            let mut closing = pin!(quorum.close());
            assert!(poll_now(closing.as_mut()).is_pending());
            let err = quorum.write(Proposal::NoOp).await.unwrap_err();
            assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
            closing.await
        };
        let offsets = (log.reader().last_offset(), log.reader().next_offset());
        assert_eq!(offsets, (0, 1));
        // No replica took its answer
        drop(answers);
        let err = in_flight.await.unwrap_err();
        assert!(matches!(err, ShardError::NotApplied { offset: 0 }), "{err}");
        Files { log, replica }.close().await.unwrap();
    });
}

/// An entry fits in a segment with the header of its record.
#[test]
fn test_max_entry_size() {
    let config = log_config_with("wal".as_ref(), 64 * 1024);
    assert_eq!(max_entry_size(&config), 64 * 1024 - 12);
}
