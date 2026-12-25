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

use std::rc::Rc;
use std::time::Duration;

use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};
use crate::fanwal::{self, Disk, Log};
use crate::log::{LogEntry, ShardLog, Watches};
use crate::quorum::{FollowerHead, Leadership};
use crate::rpc::{Append, ReplicateReceiver, Rpc};
use crate::shard::{Shard, ShardEnv, ShardHandle, Status};
use crate::statemachine::{ApplyResponse, Proposal, StateMachine};

const NAMES: [&str; 3] = ["a", "b", "c"];

struct Cluster {
    rpc: Rc<Rpc>,
    shards: Vec<Rc<ShardHandle>>,
    disks: Vec<Disk>,
}
impl Cluster {
    async fn new() -> Cluster {
        let rpc = Rc::new(Rpc::default());
        let (mut shards, mut disks) = (Vec::new(), Vec::new());
        for name in NAMES {
            let disk = Disk::default();
            let ctx = CancellationToken::new();
            let watches = Watches::at(-1);
            let log = Log::open(0, disk.clone(), watches.commit_watch().clone());
            let env = Rc::new(ShardEnv {
                member: name.into(),
                rpc: Rc::clone(&rpc),
                disk: disk.clone(),
                ctx: ctx.clone(),
            });
            let shard = Shard::open(env, log, StateMachine::open(None), watches)
                .await
                .unwrap();
            let shard = Rc::new(ShardHandle::new(ctx, shard));
            rpc.join(name, Rc::clone(&shard));
            shards.push(shard);
            disks.push(disk);
        }
        Cluster { rpc, shards, disks }
    }
    /// What the coordinator does: fence, pick the highest head, tell it to lead.
    async fn elect(&self, term: i64, members: &[usize]) -> usize {
        let mut heads = Vec::new();
        for member in members {
            heads.push((*member, self.shards[*member].new_term(term).await.unwrap()));
        }
        let best =
            |head: &(usize, crate::shard::FencedHead)| (head.1.head.term, head.1.head.offset);
        let top = heads.iter().map(best).max().unwrap();
        let leader = heads.iter().find(|head| best(head) == top).unwrap().0;
        let followers =
            heads
                .iter()
                .filter(|(member, _)| *member != leader)
                .map(|(member, fenced)| FollowerHead {
                    member: NAMES[*member].into(),
                    head: fenced.head,
                    commit_offset: fenced.commit_offset,
                });
        let leadership = Leadership {
            term,
            replication_factor: 3,
            followers: followers.collect(),
        };
        self.shards[leader]
            .become_leader(&leadership, &CancellationToken::new())
            .await
            .unwrap();
        leader
    }
    async fn put(&self, leader: usize, key: &str, value: &str) -> Result<ApplyResponse> {
        self.shards[leader].write(Proposal::put(key, value)).await
    }
    async fn value(&self, member: usize, key: &str) -> Option<String> {
        self.shards[member].storage().await.1.get(key)
    }
    /// Every entry says its own position, and the members' logs and databases agree.
    async fn check(&self, members: &[usize]) {
        sleep(Duration::from_secs(30)).await;
        let (first, first_db) = self.shards[members[0]].storage().await;
        for member in members {
            let (log, db) = self.shards[*member].storage().await;
            assert_eq!(log.head(), first.head(), "the logs end together");
            assert_eq!(
                db.snapshot().await.records,
                first_db.snapshot().await.records
            );
            assert_eq!(
                db.applied_offset(),
                log.durable_offset(),
                "everything is applied"
            );
            for offset in log.first_offset().max(first.first_offset())..log.head() {
                let mine = log.cursor(offset).unwrap().next().await.unwrap().unwrap();
                let theirs = first.cursor(offset).unwrap().next().await.unwrap().unwrap();
                assert_eq!(LogEntry::decode(&mine.bytes).offset, offset as i64);
                assert_eq!(
                    (&mine.bytes, mine.previous_crc),
                    (&theirs.bytes, theirs.previous_crc)
                );
            }
        }
    }
}
fn run(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&runtime, test);
}

#[test]
fn a_write_is_applied_on_every_member_and_answered_with_its_result() {
    run(async {
        let cluster = Cluster::new().await;
        let leader = cluster.elect(1, &[0, 1, 2]).await;
        assert_eq!(
            cluster.put(leader, "k", "1").await,
            Ok(ApplyResponse::Applied { version: 0 })
        );
        assert_eq!(
            cluster.put(leader, "k", "2").await,
            Ok(ApplyResponse::Applied { version: 1 })
        );
        let stale = Proposal::Put {
            key: "k".into(),
            value: "3".into(),
            expected: Some(0),
        };
        assert_eq!(
            cluster.shards[leader].write(stale).await,
            Ok(ApplyResponse::Rejected)
        );
        assert_eq!(
            cluster.shards[leader]
                .reader()
                .await
                .unwrap()
                .get("k")
                .unwrap(),
            "2"
        );
        assert_eq!(
            cluster.shards[1].reader().await.err(),
            Some(Error::NotLeader)
        );
        assert_eq!(cluster.put(1, "k", "4").await, Err(Error::NotLeader));
        cluster.check(&[0, 1, 2]).await;
    });
}

#[test]
fn a_failed_sync_fails_its_writes_and_their_offsets_are_taken_again() {
    run(async {
        let cluster = Cluster::new().await;
        let leader = cluster.elect(1, &[0, 1, 2]).await;
        cluster.put(leader, "k", "0").await.unwrap();
        cluster.disks[leader].hold();
        cluster.disks[leader].fail_next_sync();
        let mut promises = Vec::new();
        for value in ["1", "2", "3"] {
            promises.push(
                cluster.shards[leader]
                    .propose(Proposal::put("k", value))
                    .await
                    .unwrap(),
            );
        }
        sleep(Duration::from_millis(5)).await;
        let next_on_follower = cluster.shards[1].storage().await.0.next_offset();
        assert_eq!(
            next_on_follower, 1,
            "a follower never gets an entry that isn't durable"
        );
        cluster.disks[leader].release();
        // Writes keep coming while the log drops the failed ones
        let mut later = Vec::new();
        for value in ["4", "5", "6"] {
            later.push(
                cluster.shards[leader]
                    .propose(Proposal::put("k", value))
                    .await
                    .unwrap(),
            );
            sleep(Duration::from_micros(70)).await;
        }
        for promise in promises {
            assert_eq!(
                promise.await.unwrap(),
                Err(Error::Log(fanwal::Error::WriteFailed))
            );
        }
        let mut kept = 0;
        for promise in later {
            kept += usize::from(promise.await.unwrap().is_ok());
        }
        assert!(kept > 0, "the log goes on by itself");
        cluster.put(leader, "k", "7").await.unwrap();
        cluster.check(&[0, 1, 2]).await;
        assert_eq!(cluster.value(2, "k").await.unwrap(), "7");
    });
}

#[test]
fn a_promise_of_an_ended_term_breaks_and_its_offset_goes_to_another_entry() {
    run(async {
        let cluster = Cluster::new().await;
        assert_eq!(cluster.elect(1, &[0, 1, 2]).await, 0);
        cluster.put(0, "k", "old").await.unwrap();
        sleep(Duration::from_secs(1)).await;
        // The write reaches the followers' logs, which lose it: it stays on the leader
        // alone, and can't reach them again
        cluster.disks[1].hold();
        cluster.disks[2].hold();
        let lost = cluster.shards[0]
            .propose(Proposal::put("lost", "1"))
            .await
            .unwrap();
        sleep(Duration::from_millis(5)).await;
        cluster.rpc.take_down("b");
        cluster.rpc.take_down("c");
        for follower in [1, 2] {
            cluster.disks[follower].fail_next_sync();
            cluster.disks[follower].release();
        }
        sleep(Duration::from_millis(5)).await;
        assert_eq!(cluster.shards[0].storage().await.0.next_offset(), 2);
        assert_eq!(cluster.shards[1].storage().await.0.next_offset(), 1);
        cluster.rpc.take_down("a");
        cluster.rpc.bring_back("b");
        cluster.rpc.bring_back("c");
        let leader = cluster.elect(2, &[1, 2]).await;
        cluster.put(leader, "k", "new").await.unwrap();
        cluster.put(leader, "k", "newer").await.unwrap();
        // The old leader comes back, and is told of the term
        cluster.rpc.bring_back("a");
        let fenced = cluster.shards[0].new_term(2).await.unwrap();
        assert!(
            lost.await.is_err(),
            "the promise broke: no other entry kept it"
        );
        let follower = FollowerHead {
            member: "a".into(),
            head: fenced.head,
            commit_offset: fenced.commit_offset,
        };
        cluster.shards[leader]
            .add_follower(2, &follower)
            .await
            .unwrap();
        cluster.check(&[0, 1, 2]).await;
        assert_eq!(cluster.value(0, "lost").await, None);
        assert_eq!(cluster.value(0, "k").await.unwrap(), "newer");
        assert_eq!(
            cluster.shards[0].status().await.unwrap(),
            (Status::Follower, 2)
        );
    });
}

#[test]
fn a_new_leader_commits_what_the_last_one_left() {
    run(async {
        let cluster = Cluster::new().await;
        assert_eq!(cluster.elect(1, &[0, 1, 2]).await, 0);
        cluster.rpc.take_down("c");
        for value in 0..20 {
            cluster.put(0, "k", &value.to_string()).await.unwrap();
        }
        let leader = cluster.elect(2, &[1, 2]).await;
        assert_eq!(leader, 1, "it holds every committed entry");
        cluster.rpc.bring_back("c");
        assert_eq!(
            cluster.value(1, "k").await.unwrap(),
            "19",
            "applied before it leads"
        );
        cluster.check(&[1, 2]).await;
    });
}

#[test]
fn a_member_behind_the_log_gets_a_snapshot_and_then_the_entries() {
    run(async {
        let cluster = Cluster::new().await;
        assert_eq!(cluster.elect(1, &[0, 1]).await, 0);
        for value in 0..10 {
            cluster.put(0, "k", &value.to_string()).await.unwrap();
        }
        cluster.shards[0].storage().await.0.trim(8);
        let fenced = cluster.shards[2].new_term(1).await.unwrap();
        let follower = FollowerHead {
            member: "c".into(),
            head: fenced.head,
            commit_offset: fenced.commit_offset,
        };
        cluster.shards[0].add_follower(1, &follower).await.unwrap();
        cluster.put(0, "k", "after").await.unwrap();
        cluster.check(&[0, 1, 2]).await;
        assert_eq!(*cluster.rpc.snapshots_sent.borrow(), ["c"]);
        assert_eq!(cluster.value(2, "k").await.unwrap(), "after");
    });
}

#[test]
fn a_refused_change_leaves_the_shard_as_it_was() {
    run(async {
        let cluster = Cluster::new().await;
        let leader = cluster.elect(5, &[0, 1, 2]).await;
        let refused = cluster.shards[leader].new_term(4).await;
        assert_eq!(
            refused,
            Err(Error::InvalidTerm {
                term: 4,
                current: 5
            })
        );
        assert_eq!(
            cluster.shards[leader].status().await.unwrap(),
            (Status::Leader, 5)
        );
        cluster.put(leader, "k", "1").await.unwrap();
        // Nor does an election that its followers don't answer, once it's called off
        cluster.shards[leader].new_term(6).await.unwrap();
        cluster.rpc.take_down("b");
        cluster.rpc.take_down("c");
        let heads = NAMES[1..].iter().map(|name| FollowerHead {
            member: (*name).into(),
            head: crate::log::NO_ENTRY,
            commit_offset: -1,
        });
        let leadership = Leadership {
            term: 6,
            replication_factor: 3,
            followers: heads.collect(),
        };
        cluster.shards[leader].storage().await.1.fail_next_apply();
        let gone = CancellationToken::new();
        gone.cancel();
        let _ = cluster.shards[leader]
            .become_leader(&leadership, &gone)
            .await;
        assert!(matches!(
            cluster.shards[leader].status().await.unwrap().0,
            Status::Fenced | Status::Leader
        ));
    });
}

#[test]
fn a_clients_stream_outlives_a_re_election_and_ends_under_another_leader() {
    run(async {
        let cluster = Cluster::new().await;
        assert_eq!(cluster.elect(1, &[0, 1, 2]).await, 0);
        cluster.put(0, "k", "1").await.unwrap();
        let reader = cluster.shards[0].reader().await.unwrap();
        let stream = tokio::task::spawn_local(async move {
            reader.until_ended(std::future::pending::<()>()).await
        });
        assert_eq!(cluster.elect(2, &[0, 1, 2]).await, 0);
        sleep(Duration::from_secs(1)).await;
        assert!(!stream.is_finished());
        cluster.shards[0].new_term(3).await.unwrap();
        cluster.rpc.take_down("a");
        assert_eq!(cluster.elect(3, &[1, 2]).await, 1);
        cluster.rpc.bring_back("a");
        let fenced = cluster.shards[0].new_term(3).await.unwrap();
        let follower = FollowerHead {
            member: "a".into(),
            head: fenced.head,
            commit_offset: fenced.commit_offset,
        };
        cluster.shards[1].add_follower(3, &follower).await.unwrap();
        assert_eq!(stream.await.unwrap(), Err(Error::NotLeader));
        for shard in &cluster.shards {
            shard.close().await;
        }
    });
}

#[test]
fn a_freeze_refuses_writes_and_waits_for_the_ones_it_took() {
    run(async {
        let cluster = Cluster::new().await;
        let leader = cluster.elect(1, &[0, 1, 2]).await;
        let last = cluster.shards[leader]
            .propose(Proposal::put("k", "1"))
            .await
            .unwrap();
        assert_eq!(cluster.shards[leader].freeze(1, true).await, Ok(0));
        assert_eq!(cluster.put(leader, "k", "2").await, Err(Error::NotLeader));
        assert!(
            last.await.unwrap().is_ok(),
            "a write taken before the freeze goes on"
        );
        cluster.shards[leader].freeze(1, false).await.unwrap();
        cluster.put(leader, "k", "3").await.unwrap();
        cluster.check(&[0, 1, 2]).await;
    });
}

/// Fails, rather than hang, when a close never ends.
async fn ends<T>(close: impl Future<Output = T>) -> T {
    let ended = tokio::time::timeout(Duration::from_secs(600), close).await;
    ended.expect("the close waits for a task that doesn't end")
}

#[test]
fn a_role_ends_between_two_entries_never_in_the_middle_of_one() {
    run(async {
        let cluster = Cluster::new().await;
        let leader = cluster.elect(1, &[0, 1, 2]).await;
        let state_machine = cluster.shards[leader].reader().await.unwrap();
        state_machine.make_applies_take(Duration::from_secs(1));
        let write = Proposal::put("k", "1");
        let write = cluster.shards[leader].propose(write).await.unwrap();
        while state_machine.applies().0 == 0 {
            sleep(Duration::from_millis(1)).await;
        }
        ends(cluster.shards[leader].new_term(2)).await.unwrap();
        assert_eq!(state_machine.applies(), (1, 1), "the apply went to its end");
        assert_eq!(write.await, Ok(Ok(ApplyResponse::Applied { version: 0 })));
    });
}

#[test]
fn a_stream_whose_leader_reads_no_acks_ends_with_its_role() {
    run(async {
        let cluster = Cluster::new().await;
        cluster.shards[0].new_term(1).await.unwrap();
        let (requests, received) = tokio::sync::mpsc::channel(8);
        let (replies, _acks) = tokio::sync::mpsc::channel(1);
        let receiver = ReplicateReceiver {
            requests: received,
            replies,
        };
        let shard = Rc::clone(&cluster.shards[0]);
        let stream = tokio::task::spawn_local(async move { shard.replicate(1, receiver).await });
        for offset in 0..4 {
            let entry = LogEntry {
                term: 1,
                offset,
                value: Proposal::NoOp.encode(),
            };
            let append = Append {
                term: 1,
                entry: Some(entry),
                commit_offset: -1,
                previous_entry_crc: 0,
            };
            requests.send(append).await.unwrap();
            sleep(Duration::from_millis(5)).await;
        }
        ends(cluster.shards[0].new_term(2)).await.unwrap();
        assert_eq!(stream.await.unwrap(), Err(Error::Canceled));
    });
}

#[test]
fn closing_a_shard_ends_an_election_that_waits_for_its_followers() {
    run(async {
        let cluster = Cluster::new().await;
        assert_eq!(cluster.elect(1, &[0, 1, 2]).await, 0);
        cluster.put(0, "k", "1").await.unwrap();
        sleep(Duration::from_secs(1)).await;
        for follower in [1, 2] {
            cluster.shards[follower].new_term(2).await.unwrap();
            cluster.rpc.take_down(NAMES[follower]);
        }
        // One entry that no follower takes, so the next election has to wait for them
        let _left = cluster.shards[0]
            .propose(Proposal::put("k", "2"))
            .await
            .unwrap();
        sleep(Duration::from_secs(1)).await;
        cluster.shards[0].new_term(2).await.unwrap();
        let head = crate::log::EntryId { term: 1, offset: 0 };
        let followers = NAMES[1..].iter().map(|member| FollowerHead {
            member: (*member).into(),
            head,
            commit_offset: 0,
        });
        let leadership = Leadership {
            term: 2,
            replication_factor: 3,
            followers: followers.collect(),
        };
        let shard = Rc::clone(&cluster.shards[0]);
        let election = tokio::task::spawn_local(async move {
            shard
                .become_leader(&leadership, &CancellationToken::new())
                .await
        });
        sleep(Duration::from_secs(5)).await;
        assert!(!election.is_finished(), "it waits for a majority");
        ends(cluster.shards[0].close()).await;
        assert_eq!(election.await.unwrap(), Err(Error::Canceled));
    });
}
