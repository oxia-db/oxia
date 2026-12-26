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

//! The loop of the sessions, alone: the quorum answers its writes when the test says so.

use std::cell::{Cell, RefCell};
use std::fmt::Debug;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use oxia_async::promise;
use oxia_db::StoredSession;
use oxia_db::kvstore::tests::kv_metric;
use oxia_db::tests::{poll_now, session_of};
use oxia_proto::io::oxia::proto::v1::WriteResponse;

use super::*;
use crate::Role;
use crate::leader::session::Sessions;
use crate::leader::session::tests::at;
use crate::leader::tests::{Env, NAMESPACE, SHARD, capture_logs, simulate};
use crate::shard::ShardEnv;

/// What is live, once no session is.
const NO_SESSION: [i64; 0] = [];

/// What the quorum is asked, when it is asked nothing.
const NOTHING: [&str; 0] = [];

/// The loop doesn't wait for an answer to go on with the next call: several creations are in flight
/// at once, and each client hears of its own.
#[compio::test]
async fn several_creations_are_in_flight_at_once() {
    simulate(async |env| {
        let term = Term::new(&env, &[]);
        let calls = ["a", "b", "c"].map(|identity| term.create(identity));
        assert_eq!(term.quorum.asked(), ["create a", "create b", "create c"]);
        assert_eq!(term.live(), NO_SESSION);

        // The log drops the second, and gives its offset to the third
        for answer in [Ok(5), Err(ShardError::Rewound), Ok(6)] {
            term.quorum.answer(answer);
        }
        term.run();
        assert_eq!(term.live(), [5, 6]);
        let answers = calls.map(answer);
        assert!(
            matches!(answers, [Ok(5), Err(ShardError::Rewound), Ok(6)]),
            "{answers:?}"
        );
    })
    .await;
}

/// A creation and a close go on without their clients, who go away in the middle: a session whose
/// record is written is live, or closed.
#[compio::test]
async fn a_call_goes_on_without_its_client() {
    simulate(async |env| {
        let namespace = "sessions-without-their-clients";
        let term = Term::in_namespace(&env, namespace, &[]);
        let count = |name: &str| {
            let name = format!("oxia_server_sessions_{name}_count_total");
            kv_metric(&name, namespace).or(Some(0.0))
        };

        // The client goes away before the loop takes its call, then once the quorum has the write
        ask(term.sessions.create_session(60_000, b"a"));
        term.run();
        drop(term.create("b"));
        assert_eq!(term.quorum.asked(), ["create a", "create b"]);
        for offset in [5, 6] {
            term.quorum.answer(Ok(offset));
        }
        term.run();
        assert_eq!(term.live(), [5, 6]);
        assert_eq!(count("created"), Some(2.0));

        ask(term.sessions.close_session(5));
        term.run();
        drop(term.close(6));
        assert_eq!(term.quorum.asked(), ["delete [5]", "delete [6]"]);
        assert_eq!(count("closed"), Some(0.0));
        for offset in [7, 8] {
            term.quorum.answer(Ok(offset));
        }
        term.run();
        assert_eq!(term.live(), NO_SESSION);
        assert_eq!(count("closed"), Some(2.0));
    })
    .await;
}

/// A session leaves the live ones as the loop takes its close: whoever closes it again hears at once
/// that it isn't there, though the first close is in flight.
#[compio::test]
async fn a_session_is_closed_once() {
    simulate(async |env| {
        let term = Term::new(&env, &[(1, 60_000)]);
        let closing = term.close(1);
        let err = answer(term.close(1)).unwrap_err();
        assert!(matches!(err, ShardError::SessionNotFound), "{err}");
        assert_eq!(term.quorum.asked(), ["delete [1]"]);

        term.quorum.answer(Ok(5));
        term.run();
        answer(closing).unwrap();
    })
    .await;
}

/// The timeout of a session runs from the answer to its creation: the time that the majority takes
/// to hold its record isn't the client's.
#[compio::test]
async fn a_session_lives_from_the_answer_to_its_creation() {
    simulate(async |env| {
        let quorum = Rc::default();
        let (_sessions, mut actor) = sessions(&env, NAMESPACE, &quorum, &[]);
        let (client, _created) = promise();
        let creation = Creation {
            timeout_ms: 60_000,
            identity: b"a"[..].into(),
            client,
        };
        actor.on_call(Call::Create(creation)).await;
        assert_eq!(actor.next_expiry(), None);

        let answered_at = Instant::now();
        quorum.answer(Ok(5));
        actor.take_answer().await;
        let deadline = actor.next_expiry().unwrap();
        assert!(deadline >= answered_at + Duration::from_secs(60));
    })
    .await;
}

/// A write that the quorum refuses, as it is frozen for a split, is answered at once, though one
/// from before is in flight.
#[compio::test]
async fn a_write_that_the_quorum_refuses_is_answered_at_once() {
    let logs = capture_logs(async {
        simulate(async |env| {
            let stored: Vec<_> = (1..=129).map(|id| (id, 0)).chain([(200, 60_000)]).collect();
            let term = Term::new(&env, &stored);
            let quorum = &term.quorum;
            quorum.is_frozen.set(true);
            // The expiry forgets the sessions all the same, batch after batch: the next leader
            // restores them
            term.run();
            assert_eq!(term.live(), [200]);

            quorum.is_frozen.set(false);
            let creating = term.create("a");
            quorum.is_frozen.set(true);
            for refused in [answer(term.create("b")).map(drop), answer(term.close(200))] {
                assert_not_leader(refused);
            }
            assert_eq!(term.live(), NO_SESSION);

            assert_eq!(quorum.asked(), ["create a"]);
            quorum.answer(Ok(5));
            term.run();
            assert_eq!(answer(creating).unwrap(), 5);
        })
        .await;
    })
    .await;
    let failed = "ERROR oxia_shard::leader::session::actor: Failed to delete expired sessions \
                  error=oxia: node is not leader";
    for count in [128, 1] {
        let line = format!("{failed} count={count}");
        assert!(logs.contains(&line), "{count}: {logs:#?}");
    }
}

/// The sessions that are due expire in batches, one at a time, in the order of their deadlines.
/// The calls of the clients go on meanwhile.
#[compio::test]
async fn an_expiry_deletes_a_batch_at_a_time() {
    simulate(async |env| {
        let namespace = "sessions-batches";
        let stored: Vec<_> = (1..=266).map(|id| (id, 0)).collect();
        let term = Term::in_namespace(&env, namespace, &stored);
        let deletion =
            |ids: std::ops::RangeInclusive<i64>| format!("delete {:?}", ids.collect::<Vec<_>>());
        term.run();
        assert_eq!(term.quorum.asked(), [deletion(1..=128)]);
        let creating = term.create("a");
        assert_eq!(term.quorum.asked(), ["create a"]);
        assert_eq!(term.live().len(), 266);

        term.quorum.answer(Ok(300));
        term.run();
        assert_eq!(term.live(), (129..=266).collect::<Vec<_>>());
        assert_eq!(term.quorum.asked(), [deletion(129..=256)]);
        term.quorum.answer(Ok(301));
        term.run();
        assert_eq!(answer(creating).unwrap(), 301);
        term.quorum.answer(Ok(302));
        term.run();
        assert_eq!(term.quorum.asked(), [deletion(257..=266)]);
        term.quorum.answer(Ok(303));
        term.run();
        assert_eq!(term.quorum.asked(), NOTHING);
        assert_eq!(term.live(), [301]);
        let expired = kv_metric("oxia_server_sessions_expired_count_total", namespace);
        assert_eq!(expired, Some(266.0));
    })
    .await;
}

/// A client that keeps its session alive while the batch before it is in flight saves it: a batch
/// is checked again right before it is written.
#[compio::test]
async fn test_session_manager_expire_sessions_skips_refreshed_batch() {
    simulate(async |env| {
        let quorum = Rc::default();
        let (_sessions, mut actor) = sessions(&env, NAMESPACE, &quorum, &[]);
        for id in 1..=129 {
            actor.live.start_session(id, 10_000, b"client", at(0));
        }
        actor.expire(at(10)).await;
        assert_eq!(quorum.asked().len(), 1);
        assert_eq!(actor.next_expiry(), None);

        actor.live.reader().keep_alive(129, at(11)).unwrap();
        quorum.answer(Ok(200));
        actor.take_answer().await;
        actor.expire(at(11)).await;
        assert_eq!(quorum.asked(), NOTHING);
        assert_eq!(actor.live.reader().ids(), [129]);
        assert_eq!(actor.next_expiry(), Some(at(21)));
    })
    .await;
}

/// A keep-alive that comes once the deletion of its session is in flight is too late: its client
/// hears so from the next one, as with Go's.
#[compio::test]
async fn a_keep_alive_does_not_stop_a_deletion_that_is_in_flight() {
    simulate(async |env| {
        let term = Term::new(&env, &[(1, 0)]);
        term.run();
        assert_eq!(term.quorum.asked(), ["delete [1]"]);
        term.sessions.keep_alive(1).unwrap();

        term.quorum.answer(Ok(5));
        term.run();
        let err = term.sessions.keep_alive(1).unwrap_err();
        assert!(matches!(err, ShardError::SessionNotFound), "{err}");
        assert_eq!(term.quorum.asked(), NOTHING);
    })
    .await;
}

/// A client that closes its session while it expires has its key deleted twice, as with Go's,
/// whether its batch is in flight, or waits for the one before. It leaves the live ones once.
#[compio::test]
async fn a_session_that_is_closed_while_it_expires_is_deleted_twice() {
    simulate(async |env| {
        let namespace = "sessions-closed-while-they-expire";
        let stored: Vec<_> = (1..=129).map(|id| (id, 0)).collect();
        let term = Term::in_namespace(&env, namespace, &stored);
        term.run();
        assert_eq!(term.quorum.asked().len(), 1);
        let closing = [1, 129].map(|id| term.close(id));
        assert_eq!(term.quorum.asked(), ["delete [1]", "delete [129]"]);
        assert_eq!(term.live(), (2..=128).collect::<Vec<_>>());

        term.quorum.answer(Ok(200));
        term.run();
        assert_eq!(term.quorum.asked(), ["delete [129]"]);
        for offset in 201..=203 {
            term.quorum.answer(Ok(offset));
        }
        term.run();
        for closed in closing {
            answer(closed).unwrap();
        }
        let value = |name| kv_metric(name, namespace);
        assert_eq!(value("oxia_server_sessions_closed_count_total"), Some(2.0));
        let expired = value("oxia_server_sessions_expired_count_total");
        assert_eq!(expired, Some(129.0));
        assert_eq!(value("oxia_server_session_active_count"), Some(0.0));
    })
    .await;
}

/// As the term ends, the quorum says what became of what is in flight, and the clients hear it. The
/// calls that the loop didn't take yet hear that the term has ended.
#[compio::test]
async fn a_term_that_ends_answers_what_is_in_flight() {
    simulate(async |env| {
        let term = Term::new(&env, &[(1, 0), (2, 60_000), (3, 60_000)]);
        term.run();
        let creating = ["a", "b"].map(|identity| term.create(identity));
        let closing = term.close(2);
        let asked = ["delete [1]", "create a", "create b", "delete [2]"];
        assert_eq!(term.quorum.asked(), asked);
        let mut waiting = Box::pin(term.sessions.close_session(3));
        assert!(poll_now(waiting.as_mut()).is_pending());

        term.ctx.cancel();
        assert_not_leader(term.sessions.keep_alive(3));
        assert!(!term.run(), "the quorum didn't answer yet");
        assert_not_leader(answer(waiting));
        for answer in [
            Ok(5),
            Ok(6),
            Err(ShardError::NotApplied { offset: 7 }),
            Err(ShardError::NotApplied { offset: 8 }),
        ] {
            assert!(!term.run());
            term.quorum.answer(answer);
        }
        assert!(term.run());
        let [created, not_applied] = creating.map(answer);
        assert_eq!(created.unwrap(), 6);
        let err = not_applied.unwrap_err();
        assert!(matches!(err, ShardError::NotApplied { offset: 7 }), "{err}");
        let err = answer(closing).unwrap_err();
        assert!(matches!(err, ShardError::NotApplied { offset: 8 }), "{err}");
        assert_eq!(term.quorum.asked(), NOTHING);
    })
    .await;
}

/// The expiry of a term that ended deletes nothing, though sessions are due: neither the first
/// batch nor the next. The next leader restores them.
#[compio::test]
async fn test_session_manager_expire_sessions_of_a_stopped_manager() {
    simulate(async |env| {
        let stored: Vec<_> = (1..=129).map(|id| (id, 0)).collect();
        for batches in [0, 1] {
            let term = Term::new(&env, &stored);
            for _ in 0..batches {
                term.run();
                assert_eq!(term.quorum.asked().len(), 1);
                term.quorum.answer(Ok(200));
            }
            term.ctx.cancel();
            assert!(term.run());
            assert_eq!(term.quorum.asked(), NOTHING, "after {batches}");
        }
    })
    .await;
}

/// Once their term ended, the sessions are dropped, and the calls for them fail with NotLeader,
/// which the clients retry on the leader of the shard: it restores the sessions from the database.
#[compio::test]
async fn test_session_manager_stop() {
    simulate(async |env| {
        let namespace = "sessions-stopped";
        let active = || kv_metric("oxia_server_session_active_count", namespace);
        let term = Term::in_namespace(&env, namespace, &[(1, 10_000)]);
        assert!(!term.run());
        assert_eq!(active(), Some(1.0));
        term.ctx.cancel();
        assert!(term.run());
        assert_eq!(term.live(), NO_SESSION);
        assert_eq!(active(), Some(0.0));
        for ended in [
            term.sessions.keep_alive(1),
            term.sessions.close_session(1).await,
            term.sessions.create_session(10_000, b"a").await.map(drop),
        ] {
            assert_not_leader(ended);
        }
    })
    .await;
}

/// A session whose entry is applied as the term ends is its client's, but it isn't live here: the
/// leader of the next term restores it from the database.
#[compio::test]
async fn test_session_start_after_stop() {
    simulate(async |env| {
        let namespace = "sessions-started-after-the-stop";
        let term = Term::in_namespace(&env, namespace, &[]);
        let creating = term.create("a");
        term.ctx.cancel();
        assert!(!term.run());
        term.quorum.answer(Ok(5));
        assert!(term.run());
        assert_eq!(answer(creating).unwrap(), 5);
        assert_eq!(term.live(), NO_SESSION);
        let value = |name| kv_metric(name, namespace);
        assert_eq!(value("oxia_server_sessions_created_count_total"), Some(1.0));
        assert_eq!(value("oxia_server_session_active_count"), Some(0.0));
    })
    .await;
}

/// Every shard that leads has the future of this loop.
#[compio::test]
async fn the_future_of_the_loop_is_small() {
    simulate(async |env| {
        let (_sessions, actor) = sessions(&env, NAMESPACE, &Rc::default(), &[]);
        let size = size_of_val(&actor.run());
        assert!(size <= 1536, "{size}");
    })
    .await;
}

/// A quorum that takes the writes, and answers them when the test says so.
#[derive(Default)]
struct FakeQuorum {
    /// The writes since the last time that the test looked, as it reads them.
    asked: RefCell<Vec<String>>,
    /// The writes that wait for their answers, in their order.
    waiting: RefCell<VecDeque<Answer<Committed>>>,
    /// Whether it refuses the writes, as during a split.
    is_frozen: Cell<bool>,
}

impl ShardWriter for FakeQuorum {
    type Request = Proposal;
    type Response = Committed;

    async fn write(&self, proposal: Proposal) -> Result<Promise<Committed>, ShardError> {
        if self.is_frozen.get() {
            return Err(ShardError::NotLeader { role: Role::Leader });
        }
        let asked = match proposal {
            Proposal::CreateSession(metadata) => {
                format!("create {}", metadata.identity.escape_ascii())
            }
            Proposal::Write(request) => {
                assert_eq!(request.shard, Some(SHARD));
                let ids: Vec<_> = request.deletes.iter().map(|d| id_of(&d.key)).collect();
                format!("delete {ids:?}")
            }
            other => panic!("{other:?}"),
        };
        self.asked.borrow_mut().push(asked);
        let (resolver, committed) = promise();
        self.waiting.borrow_mut().push_back(resolver);
        Ok(Promise::new(committed))
    }
}

impl FakeQuorum {
    /// The writes since the last call.
    fn asked(&self) -> Vec<String> {
        self.asked.take()
    }

    /// Answers the oldest write that waits: its entry is applied, at this offset, or fails.
    fn answer(&self, applied: Result<i64, ShardError>) {
        let resolver = self.waiting.borrow_mut().pop_front().unwrap();
        resolver.resolve(applied.map(|offset| Committed {
            offset,
            response: WriteResponse::default(),
        }));
    }
}

/// The session whose key is `key`.
fn id_of(key: &[u8]) -> i64 {
    let hex = std::str::from_utf8(&key[key.len() - 16..]).unwrap();
    let id = i64::from_str_radix(hex, 16).unwrap();
    assert_eq!(key, session_of(id));
    id
}

/// The sessions of a new leader of the shard of `namespace`, whose database holds those that are
/// `stored`, each with its timeout in milliseconds: 0 for one that is due right away.
fn sessions(
    env: &Env,
    namespace: &str,
    quorum: &Rc<FakeQuorum>,
    stored: &[(i64, u32)],
) -> (Sessions, Actor<FakeQuorum>) {
    let (config, ctx) = (Rc::new(env.config()), CancellationToken::new());
    let env = ShardEnv::new(ctx.clone(), namespace, SHARD, config, Rc::default());
    let stored = stored.iter().map(|&(id, timeout_ms)| {
        let client_identity = b"client"[..].into();
        let session = StoredSession {
            timeout_ms,
            client_identity,
        };
        (id, session)
    });
    Sessions::new(ctx, &env, Rc::clone(quorum), stored.collect())
}

/// The sessions of a term, with a loop that runs only when the test says so.
struct Term {
    sessions: Sessions,
    quorum: Rc<FakeQuorum>,
    ctx: CancellationToken,
    actor: RefCell<Pin<Box<dyn Future<Output = ()>>>>,
}

impl Term {
    /// The term of a new leader whose database holds the sessions `stored`, as [`sessions`] takes
    /// them.
    fn new(env: &Env, stored: &[(i64, u32)]) -> Self {
        Self::in_namespace(env, NAMESPACE, stored)
    }

    /// As [`new`](Self::new), for the shard of `namespace`, whose metrics no other test shares.
    fn in_namespace(env: &Env, namespace: &str, stored: &[(i64, u32)]) -> Self {
        let quorum = Rc::default();
        let (sessions, actor) = sessions(env, namespace, &quorum, stored);
        Term {
            sessions,
            quorum,
            ctx: actor.ctx.clone(),
            actor: RefCell::new(Box::pin(actor.run())),
        }
    }

    /// Runs the loop until it waits, and says whether it has ended.
    fn run(&self) -> bool {
        poll_now(self.actor.borrow_mut().as_mut()).is_ready()
    }

    /// The sessions that a client can keep alive.
    fn live(&self) -> Vec<i64> {
        self.sessions.ids()
    }

    /// The call of the client `identity`, which creates a session. The loop has taken it.
    fn create<'a>(&'a self, identity: &'a str) -> Calling<'a, i64> {
        self.call(self.sessions.create_session(60_000, identity.as_bytes()))
    }

    /// The call of a client that closes the session `id`. The loop has taken it.
    fn close(&self, id: i64) -> Calling<'_, ()> {
        self.call(self.sessions.close_session(id))
    }

    fn call<'a, T>(
        &self,
        call: impl Future<Output = Result<T, ShardError>> + 'a,
    ) -> Calling<'a, T> {
        let mut call: Calling<'_, T> = Box::pin(call);
        assert!(poll_now(call.as_mut()).is_pending());
        self.run();
        call
    }
}

impl Actor<FakeQuorum> {
    /// Handles the next answer, as the loop does.
    async fn take_answer(&mut self) {
        let (then, answer) = answered(&mut self.in_flight).await.unwrap();
        self.on_answer(then, answer);
    }
}

/// A call of a client that waits for its answer.
type Calling<'a, T> = Pin<Box<dyn Future<Output = Result<T, ShardError>> + 'a>>;

/// Makes `call`, whose client goes away right after.
fn ask<T: Debug>(call: impl Future<Output = Result<T, ShardError>>) {
    assert!(poll_now(call).is_pending());
}

/// The answer to `call`, which has come.
fn answer<T: Debug>(call: Calling<'_, T>) -> Result<T, ShardError> {
    match poll_now(call) {
        Poll::Ready(answer) => answer,
        Poll::Pending => panic!("no answer has come"),
    }
}

/// The client hears that the shard doesn't lead: it calls again, on the leader.
fn assert_not_leader(answer: Result<(), ShardError>) {
    let err = answer.unwrap_err();
    let role = Role::Leader;
    assert!(
        matches!(err, ShardError::NotLeader { role: r } if r == role),
        "{err}"
    );
    assert_eq!(err.to_string(), "oxia: node is not leader");
}
