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

//! The actor of a shard: its main loop, which alone has its state.
//!
//! What moves the shard from one role to the next comes as messages (`message`), which the loop takes
//! one at a time, in the order in which they come, but for a later term, which goes ahead. A change
//! runs in a task of its own, with the state of the shard (`state`), and gives it back in its next
//! role: the loop never waits for anything but the next message.
//!
//! The shard closes with its context, which the loop waits for too: the change that is under way
//! ends, then the role, and then the files close.

use std::cmp::Reverse;
use std::collections::VecDeque;
use std::future::pending;
use std::mem;
use std::rc::Rc;

use oxia_async::{CancellationToken, Promise, Tasks, promise};
use oxia_db::INVALID_TERM;
use oxia_key::compare::Encoder;
use roble::Fs;
use tokio::sync::mpsc;

use crate::env::ShardEnv;
use crate::error::ShardError;
use crate::message::ShardMessage;
use crate::metrics::DirectorMetrics;
use crate::provider::ReplicationProvider;
use crate::published::Published;
use crate::state::Ended;
use crate::state::{ShardRole, ShardState};
use crate::storage;
use crate::{DirectorConfig, Role};

/// A shard, which one task runs: it waits for one message at a time, and handles it in a plain
/// function, on its own fields. Nothing else changes them.
///
/// What takes time runs beside it, one at a time: a change takes the state of the shard into a
/// task of its own, and comes back with the next one, and the messages that come meanwhile wait
/// here, in their order. A new term [goes ahead](Self::next) of them, and what waits can
/// [end](UnderWay::ends_for) the change that it waits for.
pub(crate) struct Actor<F: Fs + 'static, R: ReplicationProvider + 'static> {
    id: i64,
    config: Rc<DirectorConfig<F, R>>,
    /// Where the shard counts itself, in the role `counted`.
    metrics: Rc<DirectorMetrics>,
    counted: Option<Role>,
    published: Rc<Published<F, R>>,
    /// The context of the shard, the parent of those of its roles and of its changes.
    ctx: CancellationToken,
    messages: mpsc::UnboundedReceiver<Box<ShardMessage>>,
    /// None while a change has it, or while the files of the shard aren't open: no call opened it
    /// yet, or they didn't open again after a failure. It is boxed for the loop to be small, which
    /// every shard has all the time.
    state: Option<Box<ShardState<F, R>>>,
    under_way: Option<UnderWay<F, R>>,
    /// The messages that wait for what is under way, in the order in which they came.
    waiting: VecDeque<Box<ShardMessage>>,
    /// Whether the files opened once: the snapshots that a previous run left are gone.
    has_opened: bool,
}

/// What the shard waits for: a task that has its state, or that opens its files.
struct UnderWay<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The task, in the context of the change.
    tasks: Tasks,
    /// The term of the change, or of the shard, the later one.
    term: i64,
    /// Whether it installs the snapshot of a leader.
    is_install: bool,
    event: Promise<Event<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> UnderWay<F, R> {
    /// Whether it ends for `message`, which waits for it, rather than wait for another server that
    /// may be gone. A change that the shard would refuse ends nothing.
    ///
    /// - A later term: the member has to take part in the election.
    /// - The deletion of the shard: a split that starts over deletes members that may still be
    ///   installing a snapshot.
    /// - The next snapshot, or the next stream, of the leader whose snapshot it installs, as its
    ///   next stream takes the place of the one before: it gave up on the first, whose connection
    ///   may be dead, which the server only notices after two hours. One that doesn't say its term
    ///   may be of an earlier leader.
    fn ends_for(&self, message: &ShardMessage) -> bool {
        match message {
            ShardMessage::NewTerm { .. } => message.new_term_after(self.term).is_some(),
            ShardMessage::Delete { term, .. } => *term >= self.term,
            ShardMessage::InstallSnapshot { term, .. } | ShardMessage::Replicate { term, .. } => {
                self.is_install && *term == self.term && *term != INVALID_TERM
            }
            _ => false,
        }
    }
}

/// What a task that is under way ends with.
enum Event<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The files are open, for the change that waits ahead of the others, or don't open.
    Opened(Result<Box<ShardState<F, R>>, ShardError>),
    Changed(Ended<F, R>),
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Actor<F, R> {
    /// The shard `id` of the director of `config` and `metrics`, which no call opened yet. It
    /// takes the `messages` until `ctx` is cancelled, and its clients see `published`.
    pub(crate) fn new(
        ctx: CancellationToken,
        id: i64,
        config: Rc<DirectorConfig<F, R>>,
        metrics: Rc<DirectorMetrics>,
        published: Rc<Published<F, R>>,
        messages: mpsc::UnboundedReceiver<Box<ShardMessage>>,
    ) -> Self {
        Actor {
            id,
            config,
            metrics,
            counted: None,
            published,
            ctx,
            messages,
            state: None,
            under_way: None,
            waiting: VecDeque::new(),
            has_opened: false,
        }
    }

    /// The main loop, until the context of the shard is cancelled. Returns how its files closed.
    pub(crate) async fn run(mut self) -> Result<(), ShardError> {
        loop {
            tokio::select! {
                biased;
                () = self.ctx.cancelled() => break,
                // The last handle on the shard cancels the context as it goes
                Some(message) = self.messages.recv() => self.on_message(message),
                event = ended(&mut self.under_way) => self.on_event(event),
            }
        }
        // Apart, as every shard has this future, and few of them close
        Box::pin(self.close()).await
    }

    fn on_message(&mut self, message: Box<ShardMessage>) {
        self.waiting.push_back(message);
        self.go_on();
    }

    /// What was under way ended with `event`, or its task panicked.
    fn on_event(&mut self, event: Option<Event<F, R>>) {
        self.under_way = None;
        match event {
            Some(Event::Opened(Ok(state))) => {
                self.has_opened = true;
                self.put(Some(state));
            }
            Some(Event::Opened(Err(error))) => {
                if let Some(message) = self.waiting.pop_front() {
                    message.refuse(error);
                }
            }
            Some(Event::Changed(Ended { state, answer })) => {
                self.put(state);
                answer();
            }
            None => self.put(None),
        }
        self.go_on();
    }

    /// Starts the messages that wait, until one changes the shard. That one ends early if another
    /// that waits [puts an end to it](UnderWay::ends_for).
    fn go_on(&mut self) {
        while self.under_way.is_none()
            && let Some(message) = self.next()
        {
            match self.state.take() {
                Some(state) => self.change(state, message),
                None => self.open_for(message),
            }
        }
        if let Some(under_way) = &self.under_way {
            let mut waiting = self.waiting.iter();
            if waiting.any(|message| under_way.ends_for(message)) {
                under_way.tasks.ctx().cancel();
            }
        }
    }

    /// The message to start next: the first that came, but for a new term after the shard's, the
    /// latest of them, which goes ahead of the others. They are of earlier terms, and hear so once
    /// they start: an election doesn't wait for them, and needs this member.
    fn next(&mut self) -> Option<Box<ShardMessage>> {
        let Some(state) = &self.state else {
            // It opens the files first, if it can: the term of the shard isn't known until then
            return self.waiting.pop_front();
        };
        let term = state.replica().term().number;
        let new_terms = self
            .waiting
            .iter()
            .enumerate()
            .filter_map(|(i, message)| Some((message.new_term_after(term)?, Reverse(i))));
        if let Some((_, Reverse(i))) = new_terms.max() {
            self.overtake(i);
        }
        self.waiting.pop_front()
    }

    /// Puts the new term at `i` ahead of the messages that wait before it. A stream or a snapshot
    /// among them whose leader doesn't say its term ends, as it would once it had started: it is of
    /// an earlier term, and would be taken for one of the new term.
    fn overtake(&mut self, i: usize) {
        let overtaken: Vec<_> = self.waiting.drain(..i).collect();
        let new_term = self.waiting.pop_front();
        for message in overtaken.into_iter().rev() {
            let is_without_term = matches!(
                *message,
                ShardMessage::Replicate {
                    term: INVALID_TERM,
                    ..
                } | ShardMessage::InstallSnapshot {
                    term: INVALID_TERM,
                    ..
                }
            );
            if is_without_term {
                message.refuse(ShardError::StreamEnded);
            } else {
                self.waiting.push_front(message);
            }
        }
        if let Some(new_term) = new_term {
            self.waiting.push_front(new_term);
        }
    }

    fn change(&mut self, state: Box<ShardState<F, R>>, message: Box<ShardMessage>) {
        let ctx = self.ctx.child_token();
        let term = message.term().max(state.replica().term().number);
        let is_install = matches!(*message, ShardMessage::InstallSnapshot { .. });
        self.start(ctx.clone(), term, is_install, async move {
            Event::Changed(state.change(&ctx, *message).await)
        });
    }

    /// Opens the files of the shard for `message`, which then goes on ahead of the others. One that
    /// only a leader takes is refused.
    fn open_for(&mut self, message: Box<ShardMessage>) {
        let Some((namespace, key_sorting)) = message.opens_with() else {
            let role = Role::NotMember;
            return message.refuse(ShardError::NotLeader { role });
        };
        let (config, published) = (Rc::clone(&self.config), Rc::clone(&self.published));
        let env = ShardEnv::new(self.ctx.clone(), namespace, self.id, config, published);
        let has_opened = self.has_opened;
        self.waiting.push_front(message);
        // No call ends it early: the term of the shard isn't known until then
        let opened = Box::pin(open(env, key_sorting, has_opened));
        self.start(self.ctx.child_token(), i64::MAX, false, async move {
            Event::Opened(opened.await)
        });
    }

    /// Has a task of its own do `work`, in the context `ctx`: a change of `term`, which installs a
    /// snapshot if `is_install`.
    fn start(
        &mut self,
        ctx: CancellationToken,
        term: i64,
        is_install: bool,
        work: impl Future<Output = Event<F, R>> + 'static,
    ) {
        let tasks = Tasks::new(ctx);
        let (resolver, event) = promise();
        tasks.spawn(async move { resolver.resolve(work.await) });
        self.under_way = Some(UnderWay {
            tasks,
            term,
            is_install,
            event,
        });
    }

    /// Takes the shard back, in its next role, or without its files.
    fn put(&mut self, state: Option<Box<ShardState<F, R>>>) {
        let role = state.as_deref().map(ShardRole::role);
        if role.is_none() {
            self.published.close();
        }
        if let Some(before) = mem::replace(&mut self.counted, role) {
            self.metrics.count_of(before).dec();
        }
        if let Some(role) = role {
            self.metrics.count_of(role).inc();
        }
        self.state = state;
    }

    /// Closes the shard, whose context is cancelled. The loop has ended: nothing else needs it.
    async fn close(mut self) -> Result<(), ShardError> {
        // The callers that wait hear that the shard is closed, and so do those that come
        self.messages.close();
        while self.messages.try_recv().is_ok() {}
        self.waiting.clear();
        if self.under_way.is_some() {
            let event = ended(&mut self.under_way).await;
            self.on_event(event);
        }
        let Some(state) = self.state.take() else {
            return Ok(());
        };
        let (log, replica) = state.stop().await;
        let closed = storage::close(log, replica).await;
        self.put(None);
        match &closed {
            Ok(()) => tracing::info!(shard = self.id, "Closed the shard"),
            Err(error) => {
                tracing::error!(shard = self.id, %error, "Closed the shard with error");
            }
        }
        closed
    }
}

/// What the task that is `under_way` ends with, or none if it panicked. It never comes if there is
/// no task.
async fn ended<F: Fs + 'static, R: ReplicationProvider + 'static>(
    under_way: &mut Option<UnderWay<F, R>>,
) -> Option<Event<F, R>> {
    match under_way {
        Some(under_way) => (&mut under_way.event).await.ok(),
        None => pending().await,
    }
}

/// Opens the files of the shard of `env`, with `key_sorting` if the database is new. The snapshots
/// that a previous run left go first, unless the files opened in this one, which has its own.
async fn open<F: Fs + 'static, R: ReplicationProvider + 'static>(
    env: ShardEnv<F, R>,
    key_sorting: Option<Encoder>,
    has_opened: bool,
) -> Result<Box<ShardState<F, R>>, ShardError> {
    if !has_opened {
        let removed = env.config.databases.remove_snapshots(env.shard).await;
        removed.map_err(ShardError::Snapshots)?;
    }
    let env = Rc::new(env);
    let (log, replica) = storage::open(Rc::clone(&env), key_sorting).await?;
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        term = replica.term().number,
        commit_offset = log.reader().quorum_commit_offset(),
        "Opened the shard"
    );
    Ok(Box::new(ShardState::new(log, replica)))
}

#[cfg(test)]
#[path = "test/actor.rs"]
mod tests;
