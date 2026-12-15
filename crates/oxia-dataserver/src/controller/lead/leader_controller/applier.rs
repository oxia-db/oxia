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

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use buffa::MessageView;
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::proto::__buffa::view::oneof::log_entry_value;
use oxia_proto::proto::LogEntryValueView;
use oxia_proto::replication::LogEntry;
use roble::Fs;
use tokio::sync::oneshot;

use super::LeaderError;
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::quorum_ack_tracker::ProgressWaiter;
use crate::controller::statemachine::StateMachineError;
use crate::db::{Db, DbError};

pub(super) type Answer = oneshot::Sender<Result<WriteResponse, LeaderError>>;

#[derive(Debug)]
pub(super) struct Proposal {
    pub(super) entry: LogEntry,
    pub(super) answer: Option<Answer>,
}

#[derive(Debug, Default)]
pub(super) struct Proposals {
    queue: RefCell<VecDeque<Proposal>>,
    waker: RefCell<Option<Waker>>,
    closed: Cell<bool>,
}

impl Proposals {
    pub(super) fn push(&self, proposal: Proposal) -> Result<(), Proposal> {
        if self.closed.get() {
            return Err(proposal);
        }
        self.queue.borrow_mut().push_back(proposal);
        self.wake();
        Ok(())
    }

    pub(super) fn close(&self) {
        self.closed.set(true);
        self.wake();
    }

    fn wake(&self) {
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }

    async fn next(&self) -> Option<Proposal> {
        poll_fn(|cx| {
            if let Some(proposal) = self.queue.borrow_mut().pop_front() {
                return Poll::Ready(Some(proposal));
            }
            if self.closed.get() {
                return Poll::Ready(None);
            }
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

pub(super) async fn apply_committed<F: Fs>(
    namespace: String,
    shard: i64,
    db: Rc<Db<F>>,
    proposals: Rc<Proposals>,
    mut waiter: ProgressWaiter,
    applied_offset: Rc<Cell<i64>>,
) {
    let mut callback = WrapperUpdateCallback::default();
    let mut ended = false;
    while let Some(proposal) = proposals.next().await {
        let offset = proposal.entry.offset;
        let result = if ended || waiter.wait_for_commit_offset(offset).await.is_err() {
            ended = true;
            Err(LeaderError::NotApplied { offset })
        } else {
            match apply(&db, &proposal.entry, &mut callback).await {
                Ok(response) => {
                    applied_offset.set(offset);
                    Ok(response)
                }
                Err(LeaderError::Db(DbError::WriteRejected(rejection))) => {
                    applied_offset.set(offset);
                    Err(DbError::WriteRejected(rejection).into())
                }
                Err(error) => {
                    tracing::error!(
                        namespace,
                        shard,
                        offset,
                        %error,
                        "Failed to apply a committed entry: the term applies no other entry"
                    );
                    ended = true;
                    Err(error)
                }
            }
        };
        if ended {
            proposals.close();
        }
        if let Some(answer) = proposal.answer {
            let _ = answer.send(result);
        }
    }
}

async fn apply<F: Fs>(
    db: &Db<F>,
    entry: &LogEntry,
    callback: &mut WrapperUpdateCallback,
) -> Result<WriteResponse, LeaderError> {
    let value =
        LogEntryValueView::decode_view(&entry.value).map_err(StateMachineError::InvalidEntry)?;
    let mut response = WriteResponse::default();
    match value.value {
        Some(log_entry_value::Value::Requests(requests)) => {
            for write in requests.writes {
                db.process_write(
                    write,
                    entry.offset,
                    entry.timestamp,
                    callback,
                    &mut response,
                )
                .await?;
            }
        }
        Some(log_entry_value::Value::ControlRequest(request)) => {
            db.process_control_request(*request, entry.offset, entry.timestamp)
                .await?;
        }
        None => return Err(StateMachineError::UnknownEntryType.into()),
    }
    Ok(response)
}
