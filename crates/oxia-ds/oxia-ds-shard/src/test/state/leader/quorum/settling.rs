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

//! The tests of a quorum, whose worker here runs only when the test says so.

use std::fmt::Debug;
use std::pin::Pin;
use std::task::Poll;
use std::time::{Duration, Instant};

use buffa::Message;
use oxia_async::promise;
use oxia_ds_db::tests::{CapturedLogs, poll_now, put, puts, write_entry};
use oxia_ds_db::{Database, Db, DbReader, INVALID_OFFSET};
use oxia_proto::proto::SessionMetadata;
use oxia_proto::replication::{EntryId, LogEntry};
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::*;
use crate::log::Log;
#[cfg(not(target_env = "msvc"))]
use crate::log::tests::open_log;
use crate::state::leader::quorum::Committed;
use crate::state::leader::quorum::quorum::{MAX_APPENDS_IN_A_ROW, MAX_UNAPPLIED_WRITES, Quorum};
use crate::state::leader::quorum::{FollowerHead, Observer, Proposal, ProposalWriter, Voter};
use crate::state::leader::tests::{Env, SHARD, simulate};
use crate::tests::files::{close_files, record_term};
use crate::transport::tests::FakeReplicationProvider;
use crate::{Promise, Role};

/// The leader alone holds an entry once its disk does, and that commits it. The worker that applies has the
/// write then.
#[compio::test]
async fn a_leader_alone_commits_what_its_disk_holds() {
    simulate(async |env| {
        let mut term = Term::new(&env, 1).await;
        let _written = [term.propose(), term.propose()];
        term.run();
        assert_eq!(term.reader.next_offset(), 2);
        assert_eq!((term.committed(), term.durable()), (INVALID_OFFSET, vec![]));

        term.write_up_to(1).await;
        assert_eq!((term.committed(), term.durable()), (INVALID_OFFSET, vec![]));
        term.run();
        assert_eq!((term.committed(), term.durable()), (1, vec![0, 1]));
        term.close().await;
    })
    .await;
}

/// With two others, an entry is committed once one of them holds it too, whatever an observer holds.
#[compio::test]
async fn three_members_commit_what_two_of_them_hold() {
    simulate(async |env| {
        env.replication_provider.manual_acks.set(true);
        env.append_writes(0..1).await;
        let mut term = Term::new(&env, 3).await;
        for follower in ["f1", "f2"] {
            term.attach(follower, None).await.unwrap();
        }
        let observer = Observer {
            target_shard: Some(7),
            ..Observer::default()
        };
        term.attach("o1", Some(observer)).await.unwrap();
        let _written = [term.propose(), term.propose()];
        term.run();
        term.write_up_to(2).await;
        term.run();
        // The leader votes for both: the worker has the writes, and nothing is committed
        assert_eq!(
            (term.committed(), term.durable()),
            (INVALID_OFFSET, vec![1, 2])
        );

        for (member, offset, committed) in [("o1", 2, INVALID_OFFSET), ("f2", 1, 1), ("f1", 2, 2)] {
            let sent = async || env.replication_provider.entries(member).len() == 2;
            env.eventually(sent).await;
            env.replication_provider.ack(member, offset);
            for _ in 0..20 {
                oxia_rt::sleep(Duration::from_millis(1)).await;
                term.run();
            }
            assert_eq!(term.committed(), committed, "{member}");
        }
        term.close().await;
    })
    .await;
}

/// The members that hold the entries of an earlier term commit none of them: the first entry of
/// this term does, with those before it.
#[compio::test]
async fn the_entries_of_an_earlier_term_wait_for_one_of_this_term() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        let mut term = Term::new(&env, 1).await;
        term.run();
        assert_eq!(term.reader.durable_offset(), 2);
        assert_eq!(term.committed(), INVALID_OFFSET);
        let _written = term.propose();
        term.run();
        term.write_up_to(3).await;
        term.run();
        assert_eq!((term.committed(), term.durable()), (3, vec![3]));
        term.close().await;
    })
    .await;
}

/// What a follower says counts in the order in which it says it: one that starts over holds less
/// from then on, whatever it acknowledged. The commit offset doesn't go back for that.
#[compio::test]
async fn a_restart_and_the_acks_around_it_count_in_their_order() {
    simulate(async |env| {
        let (term, voter) = Term::with_voter(&env).await;
        let quorum = Rc::clone(&term.quorum);
        let members_with = |offset| quorum.state().unwrap().votes.members_with(offset);
        quorum.state().unwrap().votes.durable(9);
        voter.ack(4);
        assert_eq!((members_with(4), term.committed()), (2, 4));
        voter.restart(2);
        voter.ack(3);
        assert_eq!((members_with(3), members_with(4)), (2, 1));
        voter.restart(INVALID_OFFSET);
        assert_eq!(members_with(0), 1);
        assert_eq!(term.committed(), 4);
        term.close().await;
    })
    .await;
}

/// A write that waits for room as the term ends is in no log: whoever made it hears that the shard
/// doesn't lead, and can make it again. One that is in the log never says so.
#[compio::test]
async fn the_writes_that_wait_as_the_term_ends_are_in_no_log() {
    simulate(async |env| {
        let mut term = Term::new(&env, 1).await;
        let quorum = Rc::clone(&term.quorum);
        let in_the_log: Vec<_> = (0..MAX_UNAPPLIED_WRITES).map(|_| term.propose()).collect();
        let mut waiting = [(); 2].map(|()| Box::pin(quorum.write(Proposal::NoOp)));
        for waiting in &mut waiting {
            assert!(poll_now(waiting.as_mut()).is_pending());
        }
        term.write_up_to(MAX_UNAPPLIED_WRITES as i64 - 1).await;
        term.run();
        let _in_flight = now(quorum.propose(Proposal::NoOp)).unwrap();
        // The first that waits gets room as the term ends, and finds that it did
        drop(term.durable.try_recv().unwrap());
        quorum.ctx().cancel();
        let [has_room, waits] = waiting;
        assert_not_leader(now(has_room));
        assert_not_leader(now(quorum.has_room_for("f1")));
        assert_not_leader(now(quorum.freeze(true)));
        assert_not_leader(now(quorum.held(5000)));
        assert_not_leader(now(quorum.settle()));

        // The other hears it as the task sees that the term ended, though entries are in flight
        term.run();
        assert_not_leader(now(waits));
        assert_not_leader(now(quorum.write(Proposal::NoOp)));
        assert_not_leader(now(quorum.propose(Proposal::NoOp)));

        let log = term.close().await;
        let last = MAX_UNAPPLIED_WRITES as i64;
        assert_eq!((log.last_offset(), log.next_offset()), (last, last + 1));
        for (offset, written) in (0..).zip(in_the_log) {
            let err = written.await.unwrap_err();
            assert!(
                matches!(err, ShardError::EntryNotApplied { offset: o } if o == offset),
                "{err}"
            );
        }
    })
    .await;
}

/// The writes that aren't applied yet take the room, committed or not, and one more waits for it, in
/// its turn. What becomes of an entry gives its room back. What a new leader proposes takes none.
#[compio::test]
async fn a_write_waits_for_room_until_another_is_applied() {
    simulate(async |env| {
        let mut term = Term::new(&env, 1).await;
        let quorum = Rc::clone(&term.quorum);
        let _written: Vec<_> = (0..MAX_UNAPPLIED_WRITES).map(|_| term.propose()).collect();
        let last = MAX_UNAPPLIED_WRITES as i64 - 1;
        let mut waiting = [(); 3].map(|()| Box::pin(quorum.write(Proposal::NoOp)));
        for waiting in &mut waiting {
            assert!(poll_now(waiting.as_mut()).is_pending());
        }
        term.write_up_to(last).await;
        term.run();
        assert_eq!(term.committed(), last);
        let [mut first, mut second, mut third] = waiting;
        assert!(poll_now(first.as_mut()).is_pending());

        // Its shard waits for the new leader: it takes the next offset at once
        let _of_the_leader = now(quorum.propose(Proposal::NoOp)).unwrap();
        assert_eq!(term.reader.next_offset(), last + 2);

        // One is applied: the worker finishes it
        drop(term.durable.try_recv().unwrap());
        assert!(poll_now(second.as_mut()).is_pending());
        let _first = now(first).unwrap();
        assert_eq!(term.reader.next_offset(), last + 3);

        // A freeze refuses those that wait too: they are in no log
        let mut frozen = pin!(quorum.freeze(true));
        assert!(poll_now(frozen.as_mut()).is_pending());
        drop(term.durable.try_recv().unwrap());
        assert_not_leader(now(second));
        // Its room is free at once
        assert_not_leader(poll_ready(third.as_mut()));
        assert_eq!(term.reader.next_offset(), last + 3);
        term.close().await;
    })
    .await;
}

/// A member that joins as the term ends gets nothing, however far it got: whoever adds it hears that
/// the shard doesn't lead.
#[compio::test]
async fn a_member_that_joins_as_the_term_ends_is_not_attached() {
    let observer = Observer {
        target_shard: Some(7),
        ..Observer::default()
    };
    for observer in [None, Some(observer)] {
        for has_started in [false, true] {
            simulate(async |env| {
                env.append_writes(0..3).await;
                env.replication_provider.block_truncate.set(true);
                let term = Term::new(&env, 3).await;
                let _in_the_log = term.propose();
                let quorum = Rc::clone(&term.quorum);
                let head = EntryId::default();
                let joins = attach(&quorum, term.db.reader(), "m1", head, observer.clone());
                let mut joins = Box::pin(joins);
                if has_started {
                    // It waits for the member, whose log diverges
                    assert!(poll_now(joins.as_mut()).is_pending());
                }
                quorum.ctx().cancel();
                env.replication_provider.answer_truncates();
                assert_not_leader(joins.await);
                assert_not_leader(now(quorum.remove_observer("m1", 7)));
                term.close().await;
                assert!(env.replication_provider.streams.borrow().is_empty());
            })
            .await;
        }
    }
}

/// Two calls that attach a member at once attach it once: a follower has one vote, and leaves room
/// for the others.
#[compio::test]
async fn a_member_that_joins_twice_at_once_is_attached_once() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        env.replication_provider.block_truncate.set(true);
        let term = Term::new(&env, 3).await;
        let (quorum, db) = (Rc::clone(&term.quorum), term.db.reader());
        let mut joins =
            [(); 2].map(|()| Box::pin(attach(&quorum, db, "m1", EntryId::default(), None)));
        for joins in &mut joins {
            // It isn't attached yet, and its log diverges
            assert!(poll_now(joins.as_mut()).is_pending());
        }
        env.replication_provider.answer_truncates();
        for joins in joins {
            joins.await.unwrap();
        }
        term.attach("m2", None).await.unwrap();
        assert_eq!(quorum.members(), ["m1", "m2"]);
        term.close().await;
    })
    .await;
}

/// A client can have many writes ready. It gives way to the other tasks after a few of them, those of
/// the other shards, and the one that waits for the disk.
#[compio::test]
async fn many_writes_hold_up_no_other_task() {
    simulate(async |env| {
        let (mut term, voter) = Term::with_voter(&env).await;
        let quorum = Rc::clone(&term.quorum);
        let mut many = Box::pin(async {
            let mut written = Vec::new();
            for _ in 0..2 * MAX_APPENDS_IN_A_ROW + 1 {
                written.push(quorum.write(Proposal::NoOp).await.unwrap());
            }
            written
        });
        let in_a_row = MAX_APPENDS_IN_A_ROW as i64;
        for appended in [in_a_row, 2 * in_a_row] {
            assert!(poll_now(many.as_mut()).is_pending());
            assert_eq!(term.reader.next_offset(), appended);
            term.write_up_to(appended - 1).await;
            term.run();
            voter.ack(appended - 1);
            assert_eq!(term.committed(), appended - 1);
        }
        assert_eq!(now(many).len(), 2 * MAX_APPENDS_IN_A_ROW + 1);
        term.close().await;
    })
    .await;
}

/// What is on its way as the term ends still counts: the entries that the disk then has, and the
/// acks that came. The log goes back with nothing on its way.
#[compio::test]
async fn what_is_in_flight_as_the_term_ends_counts() {
    simulate(async |env| {
        let (mut term, voter) = Term::with_voter(&env).await;
        let _written = [term.propose(), term.propose(), term.propose()];
        term.run();
        voter.ack(1);
        term.quorum.ctx().cancel();
        term.run();
        assert_eq!(term.committed(), INVALID_OFFSET);
        let committed = term.quorum.committed.clone();
        let log = term.close().await;
        assert_eq!(committed.get(), 1);
        assert_eq!((log.durable_offset(), log.next_offset()), (2, 3));
        // The next state has the log
        voter.ack(2);
        assert_eq!(committed.get(), 1);
    })
    .await;
}

/// The log goes back once nobody sends its entries any more: the next state can start it over.
#[compio::test]
async fn the_term_ends_once_no_member_gets_its_entries() {
    simulate(async |env| {
        let mut term = Term::new(&env, 3).await;
        term.attach("f1", None).await.unwrap();
        env.eventually(async || env.replication_provider.open.get() == 1)
            .await;
        term.quorum.ctx().cancel();
        // It waits for the task that has the stream
        term.run();
        assert_eq!(env.replication_provider.open.get(), 1);
        term.close().await;
        assert_eq!(env.replication_provider.open.get(), 0);
    })
    .await;
}

/// The log drops the entries in flight after the one that fails, and takes the next one at
/// the same offset, which can fail too: only the first at each offset says why. Those that failed
/// are no votes, and the worker gets none of them, which it would finish as the entry that took their offset. They leave their room.
#[compio::test]
async fn the_entries_after_one_that_fails_are_rewound() {
    let _logged = CapturedLogs::new(tracing::Level::WARN);
    simulate(async |env| {
        let mut term = Term::new(&env, 1).await;
        let quorum = Rc::clone(&term.quorum);
        let durable = || quorum.state().unwrap().votes.durable_offset();
        for round in 0..2 {
            let failed = [0, 1, 2, 0, 1].map(|after| {
                // The log refuses any entry but the next one
                let append = term.reader.wal().append(1000, b"entry");
                let room = quorum.take_room();
                let (resolver, committed) = promise();
                let offset = round + after;
                let write = PendingWrite {
                    offset,
                    proposed_at: Instant::now(),
                    resolver,
                    _room: Some(room),
                };
                quorum.in_flight(InFlight::Entry { append, write });
                (after, Promise::new(offset, committed))
            });
            // It is appended before the task knows that they failed
            let _written = term.propose();
            term.run();
            for (after, failed) in failed {
                let error = now(failed).unwrap_err();
                let rewound = matches!(error, ShardError::LogRewound);
                assert_eq!(rewound, after > 0, "{round}: {error}");
            }
            assert_eq!((durable(), term.committed()), (round - 1, round - 1));
            assert!(term.durable.is_empty());
            assert_eq!(quorum.room(), MAX_UNAPPLIED_WRITES - 1);

            term.write_up_to(round).await;
            term.run();
            assert_eq!((durable(), term.committed()), (round, round));
            assert_eq!(term.durable(), [round]);
            assert_eq!(quorum.room(), MAX_UNAPPLIED_WRITES);
        }
        term.close().await;
    })
    .await;
}

/// A freeze covers the writes made before it, also those on their way to the disk, and refuses those
/// after it until the quorum thaws.
#[compio::test]
async fn a_freeze_covers_the_writes_before_it() {
    simulate(async |env| {
        let mut term = Term::new(&env, 1).await;
        let quorum = Rc::clone(&term.quorum);
        let _before = [term.propose(), term.propose()];
        let mut frozen = Box::pin(quorum.freeze(true));
        assert!(poll_now(frozen.as_mut()).is_pending());
        assert_not_leader(now(quorum.write(Proposal::NoOp)));
        term.run();
        assert!(poll_now(frozen.as_mut()).is_pending());
        term.write_up_to(1).await;
        term.run();
        assert_eq!(now(frozen).unwrap(), 1);

        assert_not_leader(now(quorum.write(Proposal::NoOp)));
        assert_eq!(term.reader.next_offset(), 2);
        assert_eq!(now(quorum.freeze(false)).unwrap(), 1);
        let _taken = term.propose();
        assert_eq!(term.reader.next_offset(), 3);
        term.close().await;
    })
    .await;
}

/// Whoever waits for a proposal to be durable hears of it though no majority holds it. If the log
/// drops it, it hears why.
#[compio::test]
async fn a_proposal_is_durable_once_the_disk_has_it() {
    simulate(async |env| {
        let mut term = Term::new(&env, 3).await;
        let quorum = Rc::clone(&term.quorum);
        let mut durable = Box::pin(quorum.durable(term.propose()));
        assert!(poll_now(durable.as_mut()).is_pending());
        term.run();
        assert!(poll_now(durable.as_mut()).is_pending());
        term.write_up_to(0).await;
        term.run();
        now(durable).unwrap();
        assert_eq!(term.committed(), INVALID_OFFSET);

        // The log takes no more entries
        term.reader.wal().clone().close().await.unwrap();
        let mut durable = Box::pin(quorum.durable(term.propose()));
        assert!(poll_now(durable.as_mut()).is_pending());
        term.run();
        let err = now(durable).unwrap_err();
        let closed = ShardError::LogFailed(fanwal::Error::Closed);
        assert_eq!(err.to_string(), closed.to_string());
        term.close().await;
    })
    .await;
}

/// Whoever waits for a majority to hold an entry, of any term, hears of it as it does: as a follower
/// acknowledges it, or joins with it. Or it hears that the term ended first.
#[compio::test]
async fn a_majority_holds_an_entry_once_a_follower_does() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        let (mut term, voter) = Term::with_voter(&env).await;
        let quorum = Rc::clone(&term.quorum);
        let mut held = [0, 1, 2, 3].map(|offset| Box::pin(quorum.held(offset)));
        for held in &mut held {
            assert!(poll_now(held.as_mut()).is_pending());
        }
        term.run();
        voter.ack(1);
        let [first, second, mut third, mut last] = held;
        now(first).unwrap();
        now(second).unwrap();
        assert!(poll_now(third.as_mut()).is_pending());
        // This one is held already
        now(quorum.held(1)).unwrap();

        // With the entries that the leader started with
        term.attach("f2", None).await.unwrap();
        now(third).unwrap();
        assert!(poll_now(last.as_mut()).is_pending());
        assert_eq!(term.committed(), INVALID_OFFSET);
        term.close().await;
        assert_not_leader(now(last));
    })
    .await;
}

/// So does one that a follower without its files gets back with a snapshot: no ack follows, if no entry
/// does.
#[compio::test]
async fn a_majority_holds_an_entry_once_a_snapshot_has_it() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        let (term, voter) = Term::with_voter(&env).await;
        let quorum = Rc::clone(&term.quorum);
        voter.restart(INVALID_OFFSET);
        let mut held = Box::pin(quorum.held(2));
        assert!(poll_now(held.as_mut()).is_pending());
        voter.restart(2);
        now(held).unwrap();
        term.close().await;
    })
    .await;
}

/// An entry that a segment has no room for takes no offset. The offset counts too, as do the
/// bytes that a session has beside its metadata.
#[compio::test]
async fn an_entry_that_is_too_large_takes_no_offset() {
    simulate(async |env| {
        let env = env.with_segment_size(64 * 1024);
        // The offsets take a byte more from 128 on
        let before = write_entry(126, puts(vec![put("before", "v")]));
        env.append(&before).await;
        let mut term = Term::new(&env, 1).await;
        let quorum = Rc::clone(&term.quorum);
        let max = 64 * 1024 - 12;
        let write = |len: usize| Proposal::Write(puts(vec![put("k", vec![b'v'; len])]));
        let size = |len: usize| {
            let entry = LogEntry {
                term: 1,
                offset: 127,
                value: write(len).into_value().at(SHARD, 127),
                timestamp: 1,
                ..LogEntry::default()
            };
            entry.encoded_len() as usize
        };
        let largest = (0..max).rev().find(|&len| size(len) <= max).unwrap();
        assert_eq!(size(largest), max);

        let err = now(quorum.write(write(largest + 1))).unwrap_err();
        assert!(is_too_large(&err, max + 1, max), "{err}");
        let _first = term.propose();
        let err = now(quorum.write(write(largest))).unwrap_err();
        assert!(is_too_large(&err, max + 1, max), "{err}");
        let session = Proposal::CreateSession(SessionMetadata {
            identity: vec![b'i'; max],
            ..SessionMetadata::default()
        });
        let err = now(quorum.write(session)).unwrap_err();
        assert!(matches!(err, ShardError::EntryTooLarge { .. }), "{err}");
        assert_eq!(term.reader.next_offset(), 128);
        // They leave their room
        assert_eq!(quorum.room(), MAX_UNAPPLIED_WRITES - 1);

        let third = now(quorum.write(write(largest - 1))).unwrap();
        term.write_up_to(128).await;
        term.run();
        assert_eq!(term.durable(), [127, 128]);
        drop(third);
        term.close().await;
    })
    .await;
}

/// A proposal allocates its value, its promise, and what the log takes for its entry: nothing more on
/// its way (D39).
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn a_proposal_allocates_nothing_more_in_the_quorum() {
    simulate(async |env| {
        let proposals = || {
            let proposal = |_| Proposal::Write(puts(vec![put("key", "value")]));
            (0..40).map(proposal).collect::<Vec<_>>()
        };
        let mut term = Term::new(&env, 1).await;
        let config = env.config().log_config;
        let opened = open_log(&config, "alone", SHARD, INVALID_OFFSET).await;
        let log = opened.unwrap();
        let (mut in_quorum, mut alone) = (0, 1);
        // The first rounds grow the buffers
        for _ in 0..10 {
            let (made, mut promises) = (proposals(), Vec::with_capacity(40));
            let (proposed, ()) = allocated_bytes(|| {
                for proposal in made {
                    promises.push(term.write(proposal));
                }
                term.run();
            });
            term.write_up_to(term.reader.next_offset() - 1).await;
            let (settled, ()) = allocated_bytes(|| term.run());
            assert_eq!(term.durable().len(), 40);
            in_quorum = proposed + settled;

            let (made, mut promises) = (proposals(), Vec::with_capacity(40));
            let mut appends = Vec::with_capacity(40);
            let (allocated, ()) = allocated_bytes(|| {
                for proposal in made {
                    let offset = log.next_offset();
                    let entry = LogEntry {
                        term: 1,
                        offset,
                        value: proposal.into_value().at(SHARD, offset),
                        timestamp: 1,
                        ..LogEntry::default()
                    };
                    appends.push(log.append(&entry));
                    promises.push(promise::<Result<Committed, ShardError>>());
                }
                assert!(poll_now(&mut appends[0]).is_pending());
            });
            for append in appends {
                append.await.unwrap();
            }
            alone = allocated;
        }
        assert_eq!(in_quorum, alone);
        log.close().await.unwrap();
        term.close().await;
    })
    .await;
}

/// Every leader has the future of this worker.
#[compio::test]
async fn the_future_of_the_worker_is_small() {
    simulate(async |env| {
        let (quorum, _durable, settling, db) = parts(&env, 1).await;
        let size = size_of_val(&settling.settle_appends());
        assert!(size <= 1536, "{size}");
        drop(quorum);
        db.close().await.unwrap();
    })
    .await;
}

/// The files of a shard in term 1, whose log may have entries of an earlier term, with its quorum of
/// `replication_factor` members, whose task doesn't run yet.
async fn parts(env: &Env, replication_factor: u32) -> Parts {
    let (shard, (log, mut db, commit)) = env.open_files().await;
    record_term(&mut db, 1).await;
    let head = log.last_entry_id().await.unwrap();
    let ctx = CancellationToken::new();
    let (quorum, durable, settling) = Quorum::with_worker_held_back(
        ctx,
        &shard.inner.context,
        1,
        &log,
        commit,
        head,
        replication_factor,
    );
    (quorum, durable, settling, db)
}

type Fake = FakeReplicationProvider;
type Parts = (
    Quorum<SimFs, Fake>,
    mpsc::UnboundedReceiver<PendingWrite>,
    Settling<SimFs, Fake>,
    Db<SimFs>,
);

/// The quorum of a term, whose task runs only when the test says so. The disk goes on only while the
/// test waits: until then, what is appended is in flight. Nothing applies anything.
struct Term {
    quorum: Rc<Quorum<SimFs, Fake>>,
    settling: Pin<Box<dyn Future<Output = ()>>>,
    durable: mpsc::UnboundedReceiver<PendingWrite>,
    reader: Log,
    db: Db<SimFs>,
}

impl Term {
    /// The leader, alone until the test attaches others, of an ensemble of `replication_factor`.
    async fn new(env: &Env, replication_factor: u32) -> Self {
        let (quorum, durable, settling, db) = parts(env, replication_factor).await;
        Term {
            reader: quorum.log.clone(),
            quorum: Rc::new(quorum),
            settling: Box::pin(settling.settle_appends()),
            durable,
            db,
        }
    }

    /// The leader of an ensemble of three, with the vote of a follower that holds nothing yet, for
    /// the test to cast.
    async fn with_voter(env: &Env) -> (Self, Voter) {
        let term = Self::new(env, 3).await;
        let slot = term.quorum.state().unwrap().votes.join(INVALID_OFFSET);
        let voter = Voter::new(slot.unwrap(), Rc::clone(&term.quorum.state));
        (term, voter)
    }

    /// Runs the task until it waits.
    fn run(&mut self) {
        assert!(poll_now(self.settling.as_mut()).is_pending());
    }

    /// Waits until the disk has the entries up to `offset`, of which the task learns as it runs.
    async fn write_up_to(&self, offset: i64) {
        for _ in 0..1000 {
            if self.reader.durable_offset() == offset {
                return;
            }
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        panic!("the entry {offset} is not durable");
    }

    /// Writes a proposal, for which there is room.
    fn propose(&self) -> Promise<Committed> {
        self.write(Proposal::NoOp)
    }

    fn write(&self, proposal: Proposal) -> Promise<Committed> {
        let mut written = pin!(self.quorum.write(proposal));
        match poll_now(written.as_mut()) {
            Poll::Ready(written) => written.unwrap(),
            // It gave way, once
            Poll::Pending => poll_ready(written).unwrap(),
        }
    }

    /// [Attaches](attach) the member `name`, which has the last entry of the log as the term began.
    async fn attach(&self, name: &str, observer: Option<Observer>) -> Result<(), ShardError> {
        let head = self.quorum.leader_head.clone();
        attach(&self.quorum, self.db.reader(), name, head, observer).await
    }

    fn committed(&self) -> i64 {
        self.quorum.committed.get()
    }

    /// The offsets of the writes that came to the worker since the last call, as they are durable.
    fn durable(&mut self) -> Vec<i64> {
        let writes = std::iter::from_fn(|| self.durable.try_recv().ok());
        writes.map(|write| write.offset).collect()
    }

    /// Ends the term, and closes its files. Returns what still tells how far the log went.
    async fn close(self) -> Log {
        // The quorum waits for the tasks that it started, and not for this one
        self.quorum.tasks.ctx().cancel();
        self.settling.await;
        let log = self.quorum.log.clone();
        self.quorum.close().await.unwrap();
        // The test may have closed the log
        let _ = close_files(log, self.db).await;
        self.reader
    }
}

/// Has `quorum` attach the member `name`, whose log ends at `head`: an observer if it is one, or else
/// a follower.
async fn attach(
    quorum: &Quorum<SimFs, Fake>,
    db: &DbReader<SimFs>,
    name: &str,
    head_entry_id: EntryId,
    observer: Option<Observer>,
) -> Result<(), ShardError> {
    let ctx = CancellationToken::new();
    let head = FollowerHead {
        name: name.to_owned(),
        head_entry_id,
        commit_offset: None,
    };
    match observer {
        Some(observer) => quorum.add_observer(&ctx, &observer, &head, db).await,
        None => quorum.add_follower(&ctx, &head, db).await,
    }
}

/// What `future` gives, which it has already.
fn now<T>(future: impl Future<Output = T>) -> T {
    poll_ready(pin!(future))
}

fn poll_ready<T>(future: Pin<&mut impl Future<Output = T>>) -> T {
    match poll_now(future) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("it waits"),
    }
}

fn assert_not_leader<T: Debug>(result: Result<T, ShardError>) {
    let err = result.unwrap_err();
    let role = Role::Leader;
    assert!(
        matches!(err, ShardError::NotLeader { role: r } if r == role),
        "{err}"
    );
}

fn is_too_large(err: &ShardError, expected_size: usize, expected_max: usize) -> bool {
    matches!(err, ShardError::EntryTooLarge { size, max }
        if (*size, *max) == (expected_size, expected_max))
}
