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

use std::collections::VecDeque;
use std::future::pending;
use std::rc::Rc;

use oxia_async::{CancellationToken, Promise, promise};
use oxia_key::compare::Encoder;
use roble::Fs;
use tokio::sync::mpsc;

use super::call::{Call, Change, Ended};
use super::{Published, ShardEnv, ShardRole, ShardState};
use crate::error::ShardError;
use crate::files::Files;
use crate::rpc::ReplicationRpc;
use crate::{DirectorConfig, Role};

/// A shard, which one task runs: it waits for one message at a time, and handles it in a plain
/// function, on its own fields. Nothing else changes them.
///
/// What takes time runs beside it, one at a time: a change takes the state of the shard into a
/// task of its own, and comes back with the next one, and the calls that come meanwhile wait here,
/// in their order.
pub(super) struct Actor<F: Fs + 'static, R: ReplicationRpc + 'static> {
    id: i64,
    config: Rc<DirectorConfig<F, R>>,
    published: Rc<Published<F, R>>,
    /// The context of the shard, the parent of those of its roles and of its changes.
    ctx: CancellationToken,
    calls: mpsc::UnboundedReceiver<Call<F, R>>,
    /// None while a change has it, or while the files of the shard aren't open: no call opened it
    /// yet, or they didn't open again after a failure. It is boxed for the loop to be small, which
    /// every shard has all the time.
    state: Option<Box<ShardState<F, R>>>,
    /// What the shard waits for: a task that has its state, or that opens its files.
    under_way: Option<Promise<Event<F, R>>>,
    /// The calls that wait for what is under way, in the order in which they came.
    waiting: VecDeque<Call<F, R>>,
    /// Whether the files opened once: the snapshots that a previous run left are gone.
    has_opened: bool,
}

/// What a task that is under way ends with.
enum Event<F: Fs + 'static, R: ReplicationRpc + 'static> {
    /// The files are open, for the change that waits ahead of the others, or don't open.
    Opened(Result<Box<ShardState<F, R>>, ShardError>),
    Changed(Ended<F, R>),
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Actor<F, R> {
    /// The shard `id` of the director of `config`, which no call opened yet. It takes the `calls`
    /// until `ctx` is cancelled, and its clients see `published`.
    pub(super) fn new(
        id: i64,
        config: Rc<DirectorConfig<F, R>>,
        published: Rc<Published<F, R>>,
        ctx: CancellationToken,
        calls: mpsc::UnboundedReceiver<Call<F, R>>,
    ) -> Self {
        Actor {
            id,
            config,
            published,
            ctx,
            calls,
            state: None,
            under_way: None,
            waiting: VecDeque::new(),
            has_opened: false,
        }
    }

    /// The main loop, until the context of the shard is cancelled. Returns how its files closed.
    pub(super) async fn run(mut self) -> Result<(), ShardError> {
        loop {
            tokio::select! {
                biased;
                () = self.ctx.cancelled() => break,
                // The last handle on the shard cancels the context as it goes
                Some(call) = self.calls.recv() => self.on_call(call),
                event = ended(&mut self.under_way) => self.on_event(event),
            }
        }
        // Apart, as every shard has this future, and few of them close
        Box::pin(self.close()).await
    }

    fn on_call(&mut self, call: Call<F, R>) {
        self.waiting.push_back(call);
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
                if let Some(Call::Change(change)) = self.waiting.pop_front() {
                    change.refuse(error);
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

    /// Starts the calls that wait, until one changes the shard.
    fn go_on(&mut self) {
        while self.under_way.is_none()
            && let Some(call) = self.waiting.pop_front()
        {
            match call {
                Call::Look(look) => look(self.state.as_deref()),
                Call::Change(change) => match self.state.take() {
                    Some(state) => self.change(state, change),
                    None => self.open_for(change),
                },
            }
        }
    }

    fn change(&mut self, state: Box<ShardState<F, R>>, change: Box<Change>) {
        let ctx = self.ctx.child_token();
        self.start(async move { Event::Changed(change.run(*state, &ctx).await) });
    }

    /// Opens the files of the shard for `change`, which then goes on ahead of the others. One that
    /// only a leader takes is refused.
    fn open_for(&mut self, change: Box<Change>) {
        let Some((namespace, key_sorting)) = change.opens_with() else {
            let role = Role::NotMember;
            return change.refuse(ShardError::NotLeader { role });
        };
        let (config, published) = (Rc::clone(&self.config), Rc::clone(&self.published));
        let env = ShardEnv::new(namespace, self.id, config, self.ctx.clone(), published);
        let has_opened = self.has_opened;
        self.waiting.push_front(Call::Change(change));
        let opened = Box::pin(open(env, key_sorting, has_opened));
        self.start(async move { Event::Opened(opened.await) });
    }

    /// Has a task of its own do `work`.
    fn start(&mut self, work: impl Future<Output = Event<F, R>> + 'static) {
        let (resolver, event) = promise();
        let task = async move { resolver.resolve(work.await) };
        self.config.runtime.spawn(task).detach();
        self.under_way = Some(event);
    }

    /// Takes the shard back, in its next role, or without its files.
    fn put(&mut self, state: Option<Box<ShardState<F, R>>>) {
        if state.is_none() {
            self.published.close();
        }
        self.state = state;
    }

    /// Closes the shard, whose context is cancelled. The loop has ended: nothing else needs it.
    async fn close(mut self) -> Result<(), ShardError> {
        // The callers that wait hear that the shard is closed, and so do those that come
        self.calls.close();
        while self.calls.try_recv().is_ok() {}
        self.waiting.clear();
        if self.under_way.is_some() {
            let event = ended(&mut self.under_way).await;
            self.on_event(event);
        }
        let Some(state) = self.state.take() else {
            return Ok(());
        };
        let closed = state.stop().await.close().await;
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
async fn ended<F: Fs + 'static, R: ReplicationRpc + 'static>(
    under_way: &mut Option<Promise<Event<F, R>>>,
) -> Option<Event<F, R>> {
    match under_way {
        Some(event) => event.await.ok(),
        None => pending().await,
    }
}

/// Opens the files of the shard of `env`, with `key_sorting` if the database is new. The snapshots
/// that a previous run left go first, unless the files opened in this one, which has its own.
async fn open<F: Fs + 'static, R: ReplicationRpc + 'static>(
    env: ShardEnv<F, R>,
    key_sorting: Option<Encoder>,
    has_opened: bool,
) -> Result<Box<ShardState<F, R>>, ShardError> {
    if !has_opened {
        let removed = env.config.databases.remove_snapshots(env.shard).await;
        removed.map_err(ShardError::Snapshots)?;
    }
    let env = Rc::new(env);
    let files = Files::open(Rc::clone(&env), key_sorting).await?;
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        term = files.replica.term().number,
        commit_offset = files.log.reader().quorum_commit_offset(),
        "Opened the shard"
    );
    Ok(Box::new(files.into()))
}

#[cfg(test)]
#[path = "../test/shard/actor.rs"]
mod tests;
