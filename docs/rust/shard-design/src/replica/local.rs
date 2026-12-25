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

use std::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::error::Result;
use crate::fanwal::{self, Cursor, Log};
use crate::log::{LogEntry, ShardLog, Watches};
use crate::oxia_async::{Resolver, Tasks};
use crate::statemachine::{ApplyResponse, StateMachine};

pub type ResolverSender = mpsc::UnboundedSender<(i64, Resolver<Result<ApplyResponse>>)>;
pub type ResolverReceiver = mpsc::UnboundedReceiver<(i64, Resolver<Result<ApplyResponse>>)>;

/// Applies the committed entries to the state machine, on every member.
pub struct Local {
    tasks: Tasks,
}
impl Local {
    /// Starts after the last entry that the database holds. A leader gives the
    /// `resolvers` of its proposals; they belong to its term, so a Local never
    /// outlives a role.
    pub async fn new(
        ctx: CancellationToken,
        log: &Log,
        watches: Watches,
        state_machine: StateMachine,
        resolvers: Option<ResolverReceiver>,
    ) -> Result<Local> {
        let cursor = log.cursor_after(state_machine.applied_offset())?;
        let tasks = Tasks::new(ctx);
        let applying = Applying {
            ctx: tasks.ctx().clone(),
            cursor,
            watches,
            state_machine,
            resolvers,
        };
        tasks.spawn(async move {
            if let Err(error) = applying.run().await {
                eprintln!("the log failed under the Local: {error:?}");
            }
        });
        Ok(Local { tasks })
    }

    /// Ends after the entry that it applies, if it applies one.
    pub async fn close(self) {
        self.tasks.close().await;
    }
}

struct Applying {
    ctx: CancellationToken,
    cursor: Cursor,
    watches: Watches,
    state_machine: StateMachine,
    resolvers: Option<ResolverReceiver>,
}

impl Applying {
    async fn run(mut self) -> Result<()> {
        let mut commit = self.watches.subscribe();
        let mut waiting = None;
        loop {
            let offset = self.cursor.offset() as i64;
            // Between two entries: here it can end
            tokio::select! { biased;
                () = self.ctx.cancelled() => return Ok(()),
                () = commit.wait(self.cursor.offset()) => {}
            }
            // Committed, so durable here: the cursor doesn't wait for it
            let entry = self.cursor.next().await?.ok_or(fanwal::Error::Closed)?;
            let entry = LogEntry::decode(&entry.bytes);
            // A strict append makes it so; a log written before it may not be
            assert_eq!(entry.offset, offset, "an entry says its own position");
            let Some(response) = self.apply_with_retries(&entry).await else {
                return Ok(());
            };
            self.watches.set_applied(offset);
            if waiting.is_none() {
                waiting = self.resolvers.as_mut().and_then(|r| r.try_recv().ok());
            }
            if let Some((_, resolver)) = waiting.take_if(|(proposed, _)| *proposed == offset) {
                resolver.resolve(Ok(response));
            }
        }
    }

    /// Moving on would apply the next entries without this one: it stays on it
    /// until the database takes it. None if the role ends first.
    async fn apply_with_retries(&self, entry: &LogEntry) -> Option<ApplyResponse> {
        let mut back_off = Duration::from_millis(100);
        loop {
            // Never in a select: the database must not be left in the middle of it
            if let Ok(response) = self.state_machine.apply(entry).await {
                return Some(response);
            }
            tokio::select! { biased;
                () = self.ctx.cancelled() => return None,
                () = tokio::time::sleep(back_off) => {}
            }
            back_off = (back_off * 2).min(Duration::from_secs(60));
        }
    }
}
