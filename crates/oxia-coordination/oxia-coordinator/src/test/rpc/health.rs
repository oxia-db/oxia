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

//! The health of a data server that a test scripts.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use oxia_async::CancellationToken;
use oxia_error::Status;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;

use super::queue::Queue;
use crate::error::CoordinatorError;
use crate::rpc::HealthWatch;

type Statuses = Rc<Queue<Result<ServingStatus, Status>>>;

/// The health of a data server, as Go's `HealthClient` of `rpctest`: it serves, until the test says
/// something else.
pub struct FakeHealth {
    status: RefCell<Result<ServingStatus, Status>>,
    /// What the next checks fail with, and how many of them.
    failing_checks: RefCell<Option<(Status, usize)>>,
    checks: Cell<usize>,
    /// Cancelled while the checks are let through.
    checks_released: RefCell<CancellationToken>,
    /// What the opening of a watch fails with.
    watch_failure: RefCell<Option<Status>>,
    /// What each watch that was opened hasn't said yet.
    watches: RefCell<Vec<Statuses>>,
}

impl FakeHealth {
    pub(super) fn new() -> Self {
        let released = CancellationToken::new();
        released.cancel();
        FakeHealth {
            status: RefCell::new(Ok(ServingStatus::SERVING)),
            failing_checks: RefCell::default(),
            checks: Cell::default(),
            checks_released: RefCell::new(released),
            watch_failure: RefCell::default(),
            watches: RefCell::default(),
        }
    }

    /// Sets the health, which the checks and the watches say: a status, or what both fail with, as those
    /// of a server that is gone.
    pub fn set(&self, status: Result<ServingStatus, Status>) {
        self.set_checks(status.clone());
        self.send_to_watches(&status);
    }

    /// Sets what the checks answer, and what a watch says first, while the open watches say nothing.
    pub fn set_checks(&self, status: Result<ServingStatus, Status>) {
        *self.status.borrow_mut() = status;
    }

    /// Says `status` on the open watches alone, or ends them with an error, while the checks answer as
    /// before.
    pub fn send_to_watches(&self, status: &Result<ServingStatus, Status>) {
        for watch in self.watches.borrow().iter() {
            watch.push(status.clone());
        }
    }

    /// Fails the next `count` checks with `status`, as those of a server that is busy.
    pub fn fail_next_checks(&self, status: Status, count: usize) {
        *self.failing_checks.borrow_mut() = Some((status, count));
    }

    /// How many of the checks that [`fail_next_checks`](Self::fail_next_checks) fails are still to come.
    pub fn failing_checks(&self) -> usize {
        let failing = self.failing_checks.borrow();
        failing.as_ref().map_or(0, |(_, count)| *count)
    }

    /// How many checks came.
    pub fn checks(&self) -> usize {
        self.checks.get()
    }

    /// Holds the checks that come next, with their answers, until they are
    /// [released](Self::release_checks).
    pub fn block_checks(&self) {
        *self.checks_released.borrow_mut() = CancellationToken::new();
    }

    /// Lets the checks go on.
    pub fn release_checks(&self) {
        self.checks_released.borrow().cancel();
    }

    /// Fails the opening of the watches that come next with `failure`, if any.
    pub fn refuse_watches(&self, failure: Option<Status>) {
        *self.watch_failure.borrow_mut() = failure;
    }

    /// How many watches were opened.
    pub fn watches(&self) -> usize {
        self.watches.borrow().len()
    }

    pub(super) fn note_check(&self) {
        self.checks.set(self.checks.get() + 1);
    }

    /// Answers a check, as the health was as it came.
    pub(super) async fn take_check(&self) -> Result<ServingStatus, Status> {
        let answer = self.next_answer();
        let released = self.checks_released.borrow().clone();
        released.cancelled().await;
        answer
    }

    fn next_answer(&self) -> Result<ServingStatus, Status> {
        if let Some((status, count)) = &mut *self.failing_checks.borrow_mut()
            && *count > 0
        {
            *count -= 1;
            return Err(status.clone());
        }
        self.status.borrow().clone()
    }

    pub(super) fn watch(&self) -> Result<FakeHealthWatch, Status> {
        if let Some(failure) = &*self.watch_failure.borrow() {
            return Err(failure.clone());
        }
        let statuses = Rc::new(Queue::new());
        statuses.push(self.status.borrow().clone());
        self.watches.borrow_mut().push(Rc::clone(&statuses));
        Ok(FakeHealthWatch { statuses })
    }
}

/// A watch of the health of a data server that a test scripts.
pub struct FakeHealthWatch {
    statuses: Statuses,
}

impl HealthWatch for FakeHealthWatch {
    async fn next_status(&self) -> Result<ServingStatus, CoordinatorError> {
        Ok(self.statuses.next().await?)
    }
}
