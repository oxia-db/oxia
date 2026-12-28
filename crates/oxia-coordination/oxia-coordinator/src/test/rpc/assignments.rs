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

//! The stream of the assignments to a data server that a test scripts.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use oxia_async::CancellationToken;
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;

use super::queue::Queue;
use crate::error::CoordinatorError;
use crate::rpc::AssignmentsStream;

/// How long a test waits for the assignments.
const UPDATE_TIMEOUT: Duration = Duration::from_secs(10);

/// The streams of the assignments to a data server, as Go's `ShardAssignmentClient`: one at a time, and
/// what came over all of them.
pub struct FakeAssignments {
    updates: Rc<Queue<ShardAssignments>>,
    /// What the next send fails with, once.
    send_failure: Rc<RefCell<Option<Status>>>,
    opened: Cell<usize>,
    /// Cancelled as the last stream that was opened ends.
    ended: RefCell<CancellationToken>,
}

impl FakeAssignments {
    pub(super) fn new() -> Self {
        FakeAssignments {
            updates: Rc::new(Queue::new()),
            send_failure: Rc::default(),
            opened: Cell::default(),
            ended: RefCell::default(),
        }
    }

    /// The next assignments that the coordinator sends, for which it waits 10 s at most.
    pub async fn update(&self) -> ShardAssignments {
        let update = oxia_rt::timeout(UPDATE_TIMEOUT, self.updates.next()).await;
        update.expect("no assignments came")
    }

    /// The assignments that came and that the test hasn't taken, without a wait for more.
    pub fn take_updates(&self) -> Vec<ShardAssignments> {
        self.updates.take()
    }

    /// How many times the coordinator opened the stream, or tried to.
    pub fn opened(&self) -> usize {
        self.opened.get()
    }

    /// Fails the next send with `status`, which ends its stream.
    pub fn fail_next_send(&self, status: Status) {
        *self.send_failure.borrow_mut() = Some(status);
    }

    /// Ends the stream, as a server that restarts, while its connection goes on.
    pub fn end_stream(&self) {
        self.ended.borrow().cancel();
    }

    /// Opens a stream, which ends the one before, unless the server has a `failure`.
    pub(super) fn open(&self, failure: Option<Status>) -> Result<FakeAssignmentsStream, Status> {
        self.opened.set(self.opened.get() + 1);
        if let Some(status) = failure {
            return Err(status);
        }
        let ended = CancellationToken::new();
        self.ended.replace(ended.clone()).cancel();
        Ok(FakeAssignmentsStream {
            updates: Rc::clone(&self.updates),
            send_failure: Rc::clone(&self.send_failure),
            ended,
        })
    }
}

/// A stream of the assignments to a data server that a test scripts.
pub struct FakeAssignmentsStream {
    updates: Rc<Queue<ShardAssignments>>,
    send_failure: Rc<RefCell<Option<Status>>>,
    ended: CancellationToken,
}

impl AssignmentsStream for FakeAssignmentsStream {
    async fn send(&self, assignments: &ShardAssignments) -> Result<(), CoordinatorError> {
        if self.ended.is_cancelled() {
            return Err(CoordinatorError::StreamEnded);
        }
        if let Some(status) = self.send_failure.take() {
            self.ended.cancel();
            return Err(status.into());
        }
        self.updates.push(assignments.clone());
        Ok(())
    }

    async fn ended(&self) -> CoordinatorError {
        self.ended.cancelled().await;
        CoordinatorError::StreamEnded
    }
}
