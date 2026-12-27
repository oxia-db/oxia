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

//! The tests of the loop of a quorum, which here runs only when the test says so.

use std::fmt::Debug;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use buffa::Message;
use oxia_async::{Promise as Given, promise};
use oxia_db::tests::{poll_now, put, puts, write_entry};
use oxia_db::{Database, INVALID_OFFSET};
use oxia_proto::proto::SessionMetadata;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::*;
use crate::leader::quorum::quorum::{MAX_WAITING_PROPOSALS, Quorum, Started};
use crate::leader::quorum::{FollowerHead, Observer, Proposal, ProposalWriter};
use crate::leader::tests::{Env, SHARD, simulate};
use crate::log::Log;
use crate::log::LogReader;
#[cfg(not(target_env = "msvc"))]
use crate::log::tests::open_log;
use crate::replica::Answers;
use crate::replica::Replica;
use crate::replication::tests::FakeReplicationProvider;
use crate::shard::storage;
use crate::{Promise, Role};

/// The leader alone holds an entry once its disk does, and that commits it. The replica has its
/// answer then.
#[compio::test]
async fn a_leader_alone_commits_what_its_disk_holds() {
    simulate(async |env| {
        let mut term = Term::new(&env, 1).await;
        let _written = [term.propose(), term.propose()];
        term.run();
        assert_eq!(term.reader.next_offset(), 2);
        assert_eq!((term.committed(), term.answers()), (INVALID_OFFSET, vec![]));

        term.write_up_to(1).await;
        assert_eq!((term.committed(), term.answers()), (INVALID_OFFSET, vec![]));
        term.run();
        assert_eq!((term.committed(), term.answers()), (1, vec![0, 1]));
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
        // The leader votes for both: the replica has their answers, and nothing is committed
        assert_eq!(
            (term.committed(), term.answers()),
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
        assert_eq!((term.committed(), term.answers()), (3, vec![3]));
        term.close().await;
    })
    .await;
}

/// What a follower says counts in the order in which it says it: one that starts over holds less
/// from then on, whatever it acknowledged. The commit offset doesn't go back for that.
#[compio::test]
async fn a_restart_and_the_acks_around_it_count_in_their_order() {
    simulate(async |env| {
        let (started, mut actor, replica) = parts(&env, 3).await;
        let slot = actor.votes.join(INVALID_OFFSET).unwrap();
        let voter = Voter::new(slot, actor.to_count.clone());
        actor.votes.durable(9);
        voter.ack(4);
        voter.restart(2);
        voter.ack(3);
        let first = actor.acks.recv().await.unwrap();
        actor.on_ack(&first);
        assert_eq!(actor.votes.members_with(3), 2);
        assert_eq!(actor.votes.members_with(4), 1);
        // Those that came together count once
        assert_eq!(replica.log().quorum_commit_offset(), 3);

        voter.restart(INVALID_OFFSET);
        let restarted = actor.acks.recv().await.unwrap();
        actor.on_ack(&restarted);
        assert_eq!(actor.votes.members_with(0), 1);
        assert_eq!(replica.log().quorum_commit_offset(), 3);
        end(started, actor, replica).await;
    })
    .await;
}

/// A proposal that waits as the term ends, for the loop or for room, is in no log: whoever made it
/// hears that the shard doesn't lead, and can make it again. One that is in the log never says so.
#[compio::test]
async fn the_proposals_that_wait_as_the_term_ends_are_in_no_log() {
    simulate(async |env| {
        let mut term = Term::new(&env, 1).await;
        let in_the_log = term.propose();
        term.run();
        let waiting: Vec<_> = (0..MAX_WAITING_PROPOSALS).map(|_| term.propose()).collect();
        let quorum = Rc::clone(&term.quorum);
        let mut without_room = Box::pin(quorum.write(Proposal::NoOp));
        assert!(poll_now(without_room.as_mut()).is_pending());
        let mut call = Box::pin(quorum.has_room_for("f1"));
        assert!(poll_now(call.as_mut()).is_pending());

        quorum.ctx().cancel();
        // They hear it at once, though an entry is still on its way to the disk
        term.run();
        for written in waiting {
            assert_not_leader(now(written));
        }
        assert_not_leader(now(without_room));
        assert_not_leader(now(call));
        assert_not_leader(now(quorum.write(Proposal::NoOp)));
        assert_not_leader(now(quorum.has_room_for("f1")));

        let log = term.close().await;
        assert_eq!((log.last_offset(), log.next_offset()), (0, 1));
        let err = in_the_log.await.unwrap_err();
        assert!(matches!(err, ShardError::NotApplied { offset: 0 }), "{err}");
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
        for agrees in [false, true] {
            simulate(async |env| {
                let mut term = Term::new(&env, 3).await;
                let _in_the_log = term.propose();
                term.run();
                let quorum = Rc::clone(&term.quorum);
                let joins = attach(&quorum, &term.replica, "m1", observer.clone());
                let mut joins = Box::pin(joins);
                assert!(poll_now(joins.as_mut()).is_pending());
                if agrees {
                    // The loop says that it isn't attached, and it finds where the logs match
                    assert!(poll_now(term.actor.as_mut()).is_pending());
                    assert!(poll_now(joins.as_mut()).is_pending());
                }
                quorum.ctx().cancel();
                assert!(poll_now(term.actor.as_mut()).is_pending());
                assert_not_leader(now(joins));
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
        let mut term = Term::new(&env, 3).await;
        let quorum = Rc::clone(&term.quorum);
        let replica = &term.replica;
        let mut joins = [(); 2].map(|()| Box::pin(attach(&quorum, replica, "m1", None)));
        // Both find that it isn't attached before the loop attaches it
        while joins
            .each_mut()
            .map(|joins| poll_now(joins.as_mut()))
            .iter()
            .any(Poll::is_pending)
        {
            assert!(poll_now(term.actor.as_mut()).is_pending());
        }
        drop(joins);
        term.attach("m2", None).await.unwrap();
        let mut members = Box::pin(quorum.members());
        assert!(poll_now(members.as_mut()).is_pending());
        term.run();
        assert_eq!(now(members), ["m1", "m2"]);
        term.close().await;
    })
    .await;
}

/// The clients can make many proposals at once. The loop takes a few, after what the disk and the
/// members tell it, and gives way to the other tasks before it takes the next ones.
#[compio::test]
async fn many_proposals_hold_up_neither_the_disk_nor_the_members() {
    simulate(async |env| {
        let (mut term, voter) = Term::with_voter(&env).await;
        let _first = term.propose();
        term.run();
        term.write_up_to(0).await;
        let many = 2 * MAX_PROPOSALS_AT_ONCE;
        let _many: Vec<_> = (0..many).map(|_| term.propose()).collect();
        term.run();
        let appended = 1 + MAX_PROPOSALS_AT_ONCE as i64;
        assert_eq!(
            (term.answers(), term.reader.next_offset()),
            (vec![0], appended)
        );

        voter.ack(0);
        term.run();
        assert_eq!(term.committed(), 0);
        assert_eq!(term.reader.next_offset(), 1 + many as i64);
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
        let log = term.close().await;
        assert_eq!(log.quorum_commit_offset(), 1);
        assert_eq!((log.durable_offset(), log.next_offset()), (2, 3));
    })
    .await;
}

/// The log goes back once nobody sends its entries any more: the next role can start it over.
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
/// are no votes, and the replica gets no answer of them, which it would give for the entry that took
/// their offset.
#[compio::test]
async fn the_entries_after_one_that_fails_are_rewound() {
    simulate(async |env| {
        let (started, mut actor, replica) = parts(&env, 1).await;
        let (quorum, mut answers, log) = started;
        for round in 0..2 {
            let failed = [0, 1, 2, 0, 1].map(|after| {
                // The log refuses any entry but the next one
                let append = replica.log().wal().append(1000, b"entry");
                let (resolver, committed) = promise();
                let answer = Answer::new(round + after, Instant::now(), resolver);
                actor
                    .in_flight
                    .push_back(InFlight::Entry { append, answer });
                (after, Promise::new(committed))
            });
            // The loop takes the next one before it knows that they failed
            let written = now(quorum.write(Proposal::NoOp)).unwrap();
            actor.take_proposals();
            actor.wait_for_the_disk().await;
            for (after, failed) in failed {
                let error = now(failed).unwrap_err();
                let rewound = matches!(error, ShardError::Rewound);
                assert_eq!(rewound, after > 0, "{round}: {error}");
            }
            assert_eq!(actor.votes.durable_offset(), round - 1);
            assert_eq!(replica.log().quorum_commit_offset(), round - 1);
            assert!(answers.try_recv().is_err());

            actor.wait_for_the_disk().await;
            assert_eq!(actor.votes.durable_offset(), round);
            assert_eq!(replica.log().quorum_commit_offset(), round);
            assert_eq!(answers.try_recv().unwrap().offset, round);
            drop(written);
        }
        end((quorum, answers, log), actor, replica).await;
    })
    .await;
}

/// A freeze covers the proposals that the quorum took before it, also those that the loop didn't
/// see yet, and refuses those after it until the quorum thaws.
#[compio::test]
async fn a_freeze_covers_the_proposals_before_it() {
    simulate(async |env| {
        let mut term = Term::new(&env, 1).await;
        let quorum = Rc::clone(&term.quorum);
        let _before = [term.propose(), term.propose()];
        let mut frozen = Box::pin(quorum.freeze(true));
        assert!(poll_now(frozen.as_mut()).is_pending());
        term.run();
        assert_eq!(term.reader.next_offset(), 2);
        let after = term.propose();
        term.run();
        assert_not_leader(now(after));
        assert!(poll_now(frozen.as_mut()).is_pending());
        term.write_up_to(1).await;
        term.run();
        assert_eq!(now(frozen).unwrap(), 1);

        let refused = term.propose();
        let mut thawed = Box::pin(quorum.freeze(false));
        assert!(poll_now(thawed.as_mut()).is_pending());
        term.run();
        assert_not_leader(now(refused));
        assert_eq!(now(thawed).unwrap(), 1);
        let _taken = term.propose();
        term.run();
        assert_eq!(term.reader.next_offset(), 3);
        term.close().await;
    })
    .await;
}

/// Whoever waits for a proposal to be durable does so though the loop didn't see it yet, and hears
/// of it though no majority holds it. If the log drops it, it hears why.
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
        let closed = ShardError::Log(fanwal::Error::Closed);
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
        term.run();
        let [first, second, mut third, mut last] = held;
        now(first).unwrap();
        now(second).unwrap();
        assert!(poll_now(third.as_mut()).is_pending());
        // This one is held already
        let mut held = Box::pin(quorum.held(1));
        assert!(poll_now(held.as_mut()).is_pending());
        term.run();
        now(held).unwrap();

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

/// An entry that a segment has no room for takes no offset. The quorum says so at once, unless only
/// the loop can tell: the offset takes a byte more than it looked, or a session is made with it.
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
        let second = now(quorum.write(write(largest))).unwrap();
        let session = Proposal::CreateSession(SessionMetadata {
            identity: vec![b'i'; max],
            ..SessionMetadata::default()
        });
        let session = now(quorum.write(session)).unwrap();
        term.run();
        let err = now(second).unwrap_err();
        assert!(is_too_large(&err, max + 1, max), "{err}");
        let err = now(session).unwrap_err();
        assert!(matches!(err, ShardError::EntryTooLarge { .. }), "{err}");
        assert_eq!(term.reader.next_offset(), 128);

        let third = now(quorum.write(write(largest - 1))).unwrap();
        term.run();
        term.write_up_to(128).await;
        term.run();
        assert_eq!(term.answers(), [127, 128]);
        drop(third);
        term.close().await;
    })
    .await;
}

/// A proposal allocates its value, its promise, and what the log takes for its entry: nothing more on
/// its way through the loop (D39).
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn a_proposal_allocates_nothing_more_in_the_loop() {
    simulate(async |env| {
        let proposals = || {
            let proposal = |_| Proposal::Write(puts(vec![put("key", "value")]));
            (0..40).map(proposal).collect::<Vec<_>>()
        };
        let mut term = Term::new(&env, 1).await;
        let config = env.config().log_config;
        let opened = open_log(&config, "alone", SHARD, INVALID_OFFSET).await;
        let mut log = opened.unwrap();
        let (mut in_loop, mut alone) = (0, 1);
        // The first rounds grow the buffers
        for _ in 0..10 {
            let (made, mut promises) = (proposals(), Vec::with_capacity(40));
            let (proposed, ()) = allocated_bytes(|| {
                for proposal in made {
                    promises.push(now(term.quorum.write(proposal)).unwrap());
                }
                term.run();
            });
            term.write_up_to(term.reader.next_offset() - 1).await;
            let (settled, ()) = allocated_bytes(|| term.run());
            assert_eq!(term.answers().len(), 40);
            in_loop = proposed + settled;

            let (made, mut promises) = (proposals(), Vec::with_capacity(40));
            let mut appends = Vec::with_capacity(40);
            let (allocated, ()) = allocated_bytes(|| {
                for proposal in made {
                    let offset = log.reader().next_offset();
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
        assert_eq!(in_loop, alone);
        log.close().await.unwrap();
        term.close().await;
    })
    .await;
}

/// Every leader has the future of this loop.
#[compio::test]
async fn the_future_of_the_loop_is_small() {
    simulate(async |env| {
        let (started, actor, replica) = parts(&env, 1).await;
        let size = size_of_val(&actor.run());
        assert!(size <= 1536, "{size}");
        drop(started);
        replica.into_db().await.close().await.unwrap();
    })
    .await;
}

/// The files of a shard in term 1, whose log may have entries of an earlier term, with its quorum of
/// `replication_factor` members, whose loop doesn't run yet.
async fn parts(env: &Env, replication_factor: u32) -> Parts {
    let (log, mut replica) = env.open_files().await;
    replica.set_term(1, None).await.unwrap();
    let head = log.reader().last_entry_id().await.unwrap();
    let ctx = CancellationToken::new();
    let (started, actor) = Quorum::new(ctx, &replica, log, head, replication_factor);
    (started, actor, replica)
}

type Fake = FakeReplicationProvider;
type Parts = (
    Started<SimFs, Fake>,
    Actor<SimFs, Fake>,
    Replica<SimFs, Fake>,
);

/// Ends the term of `actor`, which didn't run, and closes the files.
async fn end(
    (quorum, _answers, log): Started<SimFs, Fake>,
    actor: Actor<SimFs, Fake>,
    replica: Replica<SimFs, Fake>,
) {
    let ((), log) = tokio::join!(actor.run(), quorum.close(log));
    storage::close(log, replica).await.unwrap();
}

impl Actor<SimFs, Fake> {
    /// Handles what the disk settles next, as the loop does.
    async fn wait_for_the_disk(&mut self) {
        let (oldest, appended) = next_settled(&mut self.in_flight).await.unwrap();
        self.on_settled(oldest, appended).await;
    }
}

/// The quorum of a term, whose loop runs only when the test says so. The disk goes on only while the
/// test waits: until then, what the loop appends is in flight. No replica applies anything.
struct Term {
    quorum: Rc<Quorum<SimFs, Fake>>,
    actor: Pin<Box<dyn Future<Output = ()>>>,
    answers: Answers,
    log: Given<Log>,
    reader: LogReader,
    replica: Replica<SimFs, Fake>,
}

impl Term {
    /// The leader, alone until the test attaches others, of an ensemble of `replication_factor`.
    async fn new(env: &Env, replication_factor: u32) -> Self {
        Self::of(parts(env, replication_factor).await)
    }

    /// The leader of an ensemble of three, with the vote of a follower that holds nothing yet, for
    /// the test to cast.
    async fn with_voter(env: &Env) -> (Self, Voter) {
        let (started, mut actor, replica) = parts(env, 3).await;
        let slot = actor.votes.join(INVALID_OFFSET).unwrap();
        let voter = Voter::new(slot, actor.to_count.clone());
        (Self::of((started, actor, replica)), voter)
    }

    fn of((started, actor, replica): Parts) -> Self {
        let (quorum, answers, log) = started;
        Term {
            quorum: Rc::new(quorum),
            actor: Box::pin(actor.run()),
            answers,
            log,
            reader: replica.log().clone(),
            replica,
        }
    }

    /// Runs the loop until it waits.
    fn run(&mut self) {
        assert!(poll_now(self.actor.as_mut()).is_pending());
    }

    /// Waits until the disk has the entries up to `offset`, of which the loop learns as it runs.
    async fn write_up_to(&self, offset: i64) {
        for _ in 0..1000 {
            if self.reader.durable_offset() == offset {
                return;
            }
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        panic!("the entry {offset} is not durable");
    }

    /// A proposal that the quorum took, and that the loop finds as it runs.
    fn propose(&self) -> Promise<Committed> {
        now(self.quorum.write(Proposal::NoOp)).unwrap()
    }

    /// [Attaches](attach) the member `name`.
    async fn attach(&mut self, name: &str, observer: Option<Observer>) -> Result<(), ShardError> {
        let quorum = Rc::clone(&self.quorum);
        let mut attached = pin!(attach(&quorum, &self.replica, name, observer));
        loop {
            if let Poll::Ready(attached) = poll_now(attached.as_mut()) {
                return attached;
            }
            assert!(poll_now(self.actor.as_mut()).is_pending());
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    }

    fn committed(&self) -> i64 {
        self.reader.quorum_commit_offset()
    }

    /// The offsets of the entries whose answers came to the replica since the last call.
    fn answers(&mut self) -> Vec<i64> {
        let answers = std::iter::from_fn(|| self.answers.try_recv().ok());
        answers.map(|answer| answer.offset).collect()
    }

    /// Ends the term, and closes its files. Returns what still tells how far the log went.
    async fn close(self) -> LogReader {
        let ((), log) = tokio::join!(self.actor, self.quorum.close(self.log));
        let replica = self.replica;
        // The test may have closed the log
        let _ = storage::close(log, replica).await;
        self.reader
    }
}

/// Has `quorum` attach the member `name`, which has the last entry of the log as the term began: an
/// observer if it is one, or else a follower.
async fn attach(
    quorum: &Quorum<SimFs, Fake>,
    replica: &Replica<SimFs, Fake>,
    name: &str,
    observer: Option<Observer>,
) -> Result<(), ShardError> {
    let ctx = CancellationToken::new();
    let head = FollowerHead {
        name: name.to_owned(),
        head_entry_id: quorum.leader_head.clone(),
        commit_offset: None,
    };
    match observer {
        Some(observer) => quorum.add_observer(&ctx, &observer, &head, replica).await,
        None => quorum.add_follower(&ctx, &head, replica).await,
    }
}

/// What `future` gives, which it has already.
fn now<T>(future: impl Future<Output = T>) -> T {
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
