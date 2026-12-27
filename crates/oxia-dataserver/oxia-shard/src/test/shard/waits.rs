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

//! The tests of what ends the wait of a change for another server, and what doesn't.

use std::pin::pin;
use std::time::Duration;

use oxia_db::INVALID_TERM;
use oxia_db::tests::poll_now;
use oxia_rt::yield_now;

use crate::shard::*;

use crate::state::leader::tests::simulate;
use crate::{ShardControl, ShardReplication};
use oxia_stream::LocalClient;

/// A new term that failed left the shard in its own, whose leader may send a snapshot since: the repeated one
/// ends that install too.
#[compio::test]
async fn a_term_that_is_repeated_after_it_failed_ends_an_install() {
    simulate(async |env| {
        let lc = env.shard();
        lc.open(None).await.unwrap();
        lc.new_term(Some(1), None).await.unwrap();
        env.fs.fail_at(1);
        let err = lc.new_term(Some(2), None).await.unwrap_err();
        assert!(err.to_string().contains("simulated failure"), "{err}");
        env.fs.stop_failing();

        let (_leader, requests, replies) = LocalClient::open(1);
        let mut installing = pin!(lc.install_snapshot(1, None, requests, replies));
        assert!(poll_now(installing.as_mut()).is_pending());
        yield_now().await;
        let fencing = oxia_rt::timeout(Duration::from_secs(10), lc.new_term(Some(2), None));
        let fenced = fencing.await.expect("it waits for the install");
        assert_eq!(fenced.unwrap().term, 2);
        installing.await.unwrap_err();
        lc.close().await;
    })
    .await;
}

/// A member without a term doesn't know the one of the snapshot that it installs until that is whole. A call
/// of an earlier leader or coordinator that comes late ends the install, as nothing says that it is late,
/// and does what it would have done before the snapshot. The leader sends another.
#[compio::test]
async fn a_late_call_ends_the_install_of_a_member_without_a_term() {
    for late in ["new_term", "delete", "install_snapshot"] {
        simulate(async |env| {
            let lc = env.shard();
            lc.open(None).await.unwrap();
            let (_leader, requests, replies) = LocalClient::open(1);
            let mut installing = pin!(lc.install_snapshot(5, None, requests, replies));
            assert!(poll_now(installing.as_mut()).is_pending());
            yield_now().await;

            match late {
                "new_term" => {
                    assert_eq!(lc.new_term(Some(3), None).await.unwrap().term, 3);
                    // Until the coordinator repeats the term of the leader
                    let (_leader, requests, replies) = LocalClient::open(1);
                    let again = lc.install_snapshot(5, None, requests, replies).await;
                    let err = again.unwrap_err();
                    assert!(
                        matches!(
                            err,
                            ShardError::TermInvalid {
                                term: 5,
                                current: 3
                            }
                        ),
                        "{err}"
                    );
                }
                "delete" => {
                    lc.delete(3).await.unwrap();
                    // The director then makes the next one
                    assert_eq!(env.shard().open(None).await.unwrap(), INVALID_TERM);
                }
                _ => {
                    let (earlier, requests, replies) = LocalClient::open(1);
                    earlier.finish().await;
                    lc.install_snapshot(3, None, requests, replies)
                        .await
                        .unwrap();
                    // It had no chunk: the member has no term still, and takes the next snapshot
                    assert_eq!(lc.term().await, INVALID_TERM);
                }
            }
            let err = installing.await.unwrap_err();
            assert!(
                matches!(err, ShardError::ChangeFailed { .. }),
                "{late}: {err}"
            );
            lc.close().await;
        })
        .await;
    }
}

/// The next snapshot of a leader ends the install of the one before, whose connection may be dead, and that
/// one alone: what the shard waits for other members in goes on.
#[compio::test]
async fn an_install_ends_for_the_next_one_of_its_leader() {
    simulate(async |env| {
        let lc = env.shard();
        lc.open(None).await.unwrap();
        lc.new_term(Some(2), None).await.unwrap();
        let waits = lc.inner.waits.borrow().child_token();
        let (_dead, requests, replies) = LocalClient::open(1);
        let mut first = pin!(lc.install_snapshot(2, None, requests, replies));
        assert!(poll_now(first.as_mut()).is_pending());
        let (last, requests, replies) = LocalClient::open(1);
        let mut second = pin!(lc.install_snapshot(2, None, requests, replies));
        assert!(poll_now(second.as_mut()).is_pending());
        let err = first.await.unwrap_err();
        assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
        assert!(!waits.is_cancelled());
        // The leader ends the stream of the second without a chunk
        last.finish().await;
        second.await.unwrap();
        lc.close().await;
    })
    .await;
}
