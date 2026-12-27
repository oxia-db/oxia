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

//! The sessions of a term, whose quorum answers their writes when the test says so.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt::Debug;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;

use oxia_async::{CancellationToken, Resolver, promise};
use oxia_db::tests::{poll_now, session_of};
use oxia_db::{INVALID_OFFSET, StoredSession};
use oxia_proto::io::oxia::proto::v1::WriteResponse;

use crate::LeaderCount;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::state::leader::quorum::Committed;
use crate::state::leader::quorum::{Proposal, ProposalWriter};
use crate::state::leader::session::Sessions;
use crate::state::leader::tests::{Env, NAMESPACE, SHARD};
use crate::{Promise, Role};

/// What is live, once no session is.
pub(in crate::state::leader::session) const NO_SESSION: [i64; 0] = [];

/// What the quorum is asked, when it is asked nothing.
pub(in crate::state::leader::session) const NOTHING: [&str; 0] = [];

/// A quorum that takes the writes, and answers them when the test says so.
#[derive(Default)]
pub(in crate::state::leader::session) struct FakeQuorum {
    /// The writes since the last time that the test looked, as it reads them.
    asked: RefCell<Vec<String>>,
    /// The writes that wait for their answers, in their order.
    waiting: RefCell<VecDeque<Resolver<Result<Committed, ShardError>>>>,
    /// Whether it refuses the writes, as during a split, or once its term ended.
    pub(in crate::state::leader::session) is_frozen: Cell<bool>,
}

impl ProposalWriter for FakeQuorum {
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
        // The test says at which offset as it answers
        Ok(Promise::new(INVALID_OFFSET, committed))
    }
}

impl FakeQuorum {
    /// The writes since the last call.
    pub(in crate::state::leader::session) fn asked(&self) -> Vec<String> {
        self.asked.take()
    }

    /// Answers the oldest write that waits: its entry is applied, at this offset, or fails.
    pub(in crate::state::leader::session) fn answer(&self, applied: Result<i64, ShardError>) {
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

/// The sessions of a term, and their quorum.
pub(in crate::state::leader::session) struct Term {
    pub(in crate::state::leader::session) sessions: Sessions,
    pub(in crate::state::leader::session) quorum: Rc<FakeQuorum>,
}

impl Term {
    /// The term of a new leader whose database holds those that are `stored`, each with its timeout
    /// in milliseconds: 0 for one that is due right away.
    pub(in crate::state::leader::session) fn new(env: &Env, stored: &[(i64, u32)]) -> Self {
        Self::in_namespace(env, NAMESPACE, stored)
    }

    /// As [`new`](Self::new), for the shard of `namespace`, whose metrics no other test shares.
    pub(in crate::state::leader::session) fn in_namespace(
        env: &Env,
        namespace: &str,
        stored: &[(i64, u32)],
    ) -> Self {
        let (config, ctx) = (Rc::new(env.config()), CancellationToken::new());
        let shard_ctx = ShardContext::new(
            CancellationToken::new(),
            SHARD,
            config,
            LeaderCount::default(),
        );
        shard_ctx.open_in(namespace);
        let stored = stored.iter().map(|&(id, timeout_ms)| {
            let client_identity = b"client"[..].into();
            let session = StoredSession {
                timeout_ms,
                client_identity,
            };
            (id, session)
        });
        let quorum = Rc::<FakeQuorum>::default();
        let sessions = Sessions::new(ctx, &shard_ctx, Rc::clone(&quorum), stored.collect());
        Term { sessions, quorum }
    }

    /// Runs the tasks of the sessions until they wait: each step of theirs wakes the next one.
    pub(in crate::state::leader::session) async fn run(&self) {
        for _ in 0..16 {
            oxia_rt::yield_now().await;
        }
    }

    /// The sessions that a client can keep alive.
    pub(in crate::state::leader::session) fn live(&self) -> Vec<i64> {
        self.sessions.ids()
    }

    /// The call of the client `identity`, which creates a session. The quorum was asked.
    pub(in crate::state::leader::session) async fn create<'a>(
        &'a self,
        identity: &'a str,
    ) -> Calling<'a, Result<i64, ShardError>> {
        self.call(self.sessions.create_session(60_000, identity.as_bytes()))
            .await
    }

    /// The call of a client that closes the session `id`. The quorum was asked.
    pub(in crate::state::leader::session) async fn close(
        &self,
        id: i64,
    ) -> Calling<'_, Result<(), ShardError>> {
        self.call(self.sessions.close_session(id)).await
    }

    /// The end of the term, which waits for what is in flight.
    pub(in crate::state::leader::session) async fn end(&self) -> Calling<'_, ()> {
        let mut ending: Calling<'_, ()> = Box::pin(self.sessions.close());
        assert!(poll_now(ending.as_mut()).is_pending());
        self.run().await;
        ending
    }

    async fn call<'a, T>(&self, call: impl Future<Output = T> + 'a) -> Calling<'a, T> {
        let mut call: Calling<'_, T> = Box::pin(call);
        assert!(poll_now(call.as_mut()).is_pending());
        self.run().await;
        call
    }
}

/// A call that waits for its answer.
pub(in crate::state::leader::session) type Calling<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Makes `call`, whose client goes away right after.
pub(in crate::state::leader::session) fn ask<T: Debug>(
    call: impl Future<Output = Result<T, ShardError>>,
) {
    assert!(poll_now(call).is_pending());
}

/// The answer to `call`, which has come.
pub(in crate::state::leader::session) fn answer<T>(call: Calling<'_, T>) -> T {
    match poll_now(call) {
        Poll::Ready(answer) => answer,
        Poll::Pending => panic!("no answer has come"),
    }
}

/// The client hears that the shard doesn't lead: it calls again, on the leader.
pub(in crate::state::leader::session) fn assert_ended(answer: Result<(), ShardError>) {
    let err = answer.unwrap_err();
    let role = Role::Leader;
    assert!(
        matches!(err, ShardError::NotLeader { role: r } if r == role),
        "{err}"
    );
    assert_eq!(err.to_string(), "oxia: node is not leader");
}
