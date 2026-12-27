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

//! A shard on this server: what the traits of its callers are implemented for.

use std::cell::Cell;
use std::fmt;
use std::rc::Rc;

use oxia_async::{CancellationToken, Tasks};
use oxia_metrics::UpDownCounter;
use roble::Fs;
use tokio::sync::mpsc;

use crate::change::{Answer, ShardChange};
use crate::error::ShardError;
use crate::event_loop::run_event_loop;
use crate::published::Published;
use crate::replication::ReplicationProvider;
use crate::state::leader::Serving;
use crate::{DirectorConfig, Role};

/// A shard of a [`Director`](crate::Director), on this server, beside its other members on theirs. It
/// has the traits of all of its callers. The clients take what it publishes, and the other calls are
/// changes for its event loop to make.
///
/// The calls of the coordinator and of the leaders of other servers open it, and move it from one
/// role to the next, one at a time, in the order in which they come. A call goes on to its end even
/// if its caller goes away, but for [`become_leader`](crate::ShardControl::become_leader). A later
/// [term](crate::ShardControl::new_term) goes ahead of the calls that wait. The one under way ends early
/// for it, if it waits for another server, and so it does for the
/// [deletion](crate::ShardControl::delete) of the shard, and for the next
/// [snapshot](crate::ShardReplication::install_snapshot) of the same leader.
///
/// Once it is [closed](Self::close), or [deleted](crate::ShardControl::delete), or once the server closes,
/// it refuses every call, with [`ShardError::Closed`].
///
/// It closes once its last holder drops it too.
pub struct Shard<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(crate) fields: Rc<Fields<F, R>>,
    /// To the event loop, which takes them in their order.
    changes: mpsc::UnboundedSender<Box<ShardChange>>,
    /// The event loop, in the context of the shard: once it is cancelled, the shard is closed, or
    /// closes. It answers no call from then on: another member may lead it since, and what this one
    /// has is then old.
    pub(crate) tasks: Tasks,
}

/// The fields of a [`Shard`] that its event loop needs too. They are apart from it, as the loop
/// closes the files once the last holder of the shard has dropped it.
pub(crate) struct Fields<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(crate) id: i64,
    pub(crate) config: Rc<DirectorConfig<F, R>>,
    /// The parent of the contexts of its roles and of its changes.
    pub(crate) ctx: CancellationToken,
    pub(crate) published: Rc<Published<F, R>>,
    /// How the files closed, for the first who closes the shard. The loop sets it as the last that it
    /// does: until then, and if it panics, it is [`ShardError::Closed`].
    pub(crate) closed: Cell<Result<(), ShardError>>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Drop for Shard<F, R> {
    /// No client is left to serve. What the leader published has a handle on the database, and on
    /// the quorum, whose environment has a handle on it: nothing else would free them if the loop
    /// goes before it closes the shard, as when its server fails to start.
    fn drop(&mut self) {
        self.fields.published.close();
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> fmt::Debug for Shard<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shard")
            .field("id", &self.fields.id)
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// The shard `id` of the director of `config`, which no call opened yet. `ctx` is its context. It
    /// counts itself in `leaders_count` or in `followers_count`.
    pub(crate) fn new(
        ctx: CancellationToken,
        id: i64,
        config: Rc<DirectorConfig<F, R>>,
        leaders_count: Rc<UpDownCounter>,
        followers_count: Rc<UpDownCounter>,
    ) -> Self {
        let tasks = Tasks::new(ctx.clone());
        let fields = Rc::new(Fields {
            id,
            config,
            ctx,
            published: Rc::default(),
            closed: Cell::new(Err(ShardError::Closed)),
        });
        let (changes, to_take) = mpsc::unbounded_channel();
        let shard = Rc::clone(&fields);
        tasks.spawn(run_event_loop(
            shard,
            leaders_count,
            followers_count,
            to_take,
        ));
        Shard {
            fields,
            changes,
            tasks,
        }
    }

    /// Closes the shard, as the server shuts down. Closing it again does nothing.
    ///
    /// # Errors
    ///
    /// Those of the log and of the database, which are logged too: both close even if one of them
    /// fails to. [`ShardError::Closed`] if a task that had them panicked. It closes all the same.
    pub async fn close(&self) -> Result<(), ShardError> {
        self.tasks.close().await;
        self.fields.closed.replace(Ok(()))
    }

    /// Sends the event loop the change that `change` makes with what gives its answer, which this
    /// returns. It is for `call`, as the server names it, of `term`.
    pub(crate) async fn tell<T>(
        &self,
        call: &'static str,
        term: i64,
        change: impl FnOnce(Answer<T>) -> ShardChange,
    ) -> Result<T, ShardError> {
        let (answer, answered) = Answer::new(call, self.fields.id, term);
        // A loop that has ended, or that ends, drops the change, and its answer with it
        let _ = self.changes.send(Box::new(change(answer)));
        answered.await.unwrap_or(Err(ShardError::Closed))
    }

    /// What the leader of the shard serves its clients with. A read goes on with it while the shard
    /// changes, and may hold it while it waits for the disk: the files close after the read. What
    /// waits for anything else takes the part that it needs first, as the files would wait for it too.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed, or closes.
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    pub(crate) fn leader(&self) -> Result<Rc<Serving<F, R>>, ShardError> {
        if self.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        self.fields.published.leader()
    }

    /// The [leader](Self::leader), for a call that writes. A client whose writes are frozen hears so
    /// at once: the answer of the quorum would come after those to its writes before it, which may
    /// wait for a majority until the term ends.
    ///
    /// # Errors
    ///
    /// Those of [`leader`](Self::leader), also while the writes are frozen.
    pub(crate) fn writer(&self) -> Result<Rc<Serving<F, R>>, ShardError> {
        let leader = self.leader()?;
        if leader.is_frozen.get() {
            return Err(ShardError::NotLeader { role: Role::Leader });
        }
        Ok(leader)
    }
}
