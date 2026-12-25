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

use crate::error::{Error, Result};
use crate::fanwal::{Cursor, Log};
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
        let ctx = tasks.ctx().clone();
        tasks.spawn(async move {
            let applying = apply_committed(cursor, watches, state_machine, resolvers);
            tokio::select! { biased;
                () = ctx.cancelled() => {}
                error = applying => eprintln!("the log failed under the Local: {error:?}"),
            }
        });
        Ok(Local { tasks })
    }

    pub async fn close(self) {
        self.tasks.close().await;
    }
}

async fn apply_committed(
    mut cursor: Cursor,
    watches: Watches,
    state_machine: StateMachine,
    mut resolvers: Option<ResolverReceiver>,
) -> Error {
    let mut commit = watches.subscribe();
    let mut waiting = None;
    loop {
        let offset = cursor.offset() as i64;
        commit.wait(cursor.offset()).await;
        let entry = match cursor.next().await {
            Ok(Some(entry)) => LogEntry::decode(&entry.bytes),
            Ok(None) => return crate::fanwal::Error::Closed.into(),
            Err(error) => return error.into(),
        };
        // A strict append makes it so; a log written before it may not be
        assert_eq!(entry.offset, offset, "an entry says its own position");
        let response = apply_with_retries(&state_machine, &entry).await;
        watches.set_applied(offset);
        if waiting.is_none() {
            waiting = resolvers
                .as_mut()
                .and_then(|resolvers| resolvers.try_recv().ok());
        }
        if let Some((_, resolver)) = waiting.take_if(|(proposed, _)| *proposed == offset) {
            resolver.resolve(Ok(response));
        }
    }
}

/// Moving on would apply the next entries without this one: it stays on it until
/// the database takes it, or the role ends.
async fn apply_with_retries(state_machine: &StateMachine, entry: &LogEntry) -> ApplyResponse {
    let mut back_off = Duration::from_millis(100);
    loop {
        match state_machine.apply(entry).await {
            Ok(response) => return response,
            Err(_) => tokio::time::sleep(back_off).await,
        }
        back_off = (back_off * 2).min(Duration::from_secs(60));
    }
}
