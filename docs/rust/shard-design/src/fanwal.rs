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

//! A model of fanwal, in memory, with the API that the design asks of 0.9:
//! strict appends, `next_offset`, `reset`, and watches to subscribe to. What
//! a failed sync does is what 0.8 does: the generation ends, every append not
//! durable fails, and the log goes on at its durable head.
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};

use tokio::sync::Notify;

#[derive(Clone, Debug, PartialEq)]
pub enum Error {
    OutOfOrder { offset: u64, expected: u64 },
    OutOfRange { head: u64 },
    Trimmed { first: u64 },
    BelowCommit { commit: u64 },
    WriteFailed,
    Closed,
}

#[derive(Clone, Default)]
pub struct CommitWatch(Rc<Watch>);
#[derive(Default)]
struct Watch {
    offset: Cell<Option<u64>>,
    moved: Notify,
}
impl CommitWatch {
    pub fn new(offset: Option<u64>) -> Self {
        let watch = CommitWatch::default();
        watch.0.offset.set(offset);
        watch
    }
    pub fn set(&self, offset: u64) {
        if self.0.offset.get().is_none_or(|old| offset > old) {
            self.0.offset.set(Some(offset));
            self.0.moved.notify_waiters();
        }
    }
    pub fn get(&self) -> Option<u64> {
        self.0.offset.get()
    }
    pub fn subscribe(&self) -> CommitSubscription {
        CommitSubscription(self.clone())
    }
}

/// Reads the offset of a watch, and waits for it. It can't set it.
pub struct CommitSubscription(CommitWatch);
impl CommitSubscription {
    pub fn get(&self) -> Option<u64> {
        self.0.get()
    }
    /// Returns once the watch is at `offset` or past it, at once if it is already.
    pub async fn wait(&mut self, offset: u64) {
        loop {
            let moved = self.0.0.moved.notified();
            if self.get().is_some_and(|now| now >= offset) {
                return;
            }
            moved.await;
        }
    }
}|now| now >= offset) {
                return;
            }
            moved.await;
        }
    }
}

/// The disk under a log, which a test holds or fails.
#[derive(Clone, Default)]
pub struct Disk(Rc<DiskState>);
#[derive(Default)]
struct DiskState {
    held: Cell<bool>,
    failing: Cell<usize>,
    released: Notify,
}
impl Disk {
    pub fn hold(&self) {
        self.0.held.set(true);
    }
    pub fn release(&self) {
        self.0.held.set(false);
        self.0.released.notify_waiters();
    }
    pub fn fail_next_sync(&self) {
        self.0.failing.set(self.0.failing.get() + 1);
    }
}

#[derive(Clone)]
pub struct Log(Rc<Shared>);
struct Shared {
    state: RefCell<State>,
    wakers: RefCell<Vec<Waker>>,
    work: Notify,
    disk: Disk,
    quorum: CommitWatch,
}
struct State {
    first: u64,
    head: u64,
    entries: VecDeque<Record>,
    seed: u32,
    generation: u64,
    ended: Vec<u64>,
    closed: bool,
}
#[derive(Clone)]
struct Record {
    bytes: Vec<u8>,
    previous_crc: u32,
    crc: u32,
}
impl State {
    fn next(&self) -> u64 {
        self.first + self.entries.len() as u64
    }
    fn last_crc(&self) -> u32 {
        self.entries.back().map_or(self.seed, |last| last.crc)
    }
    fn end_generation(&mut self, ended: u64, head: u64) {
        self.ended.push(ended);
        self.generation += 1;
        self.entries.truncate((head - self.first) as usize);
        self.head = head;
    }
}
impl Shared {
    fn wake(&self) {
        self.wakers.borrow_mut().drain(..).for_each(Waker::wake);
    }
}

pub struct Entry {
    pub offset: u64,
    pub bytes: Vec<u8>,
    pub previous_crc: u32,
}

impl Log {
    pub fn open(first: u64, disk: Disk, quorum: CommitWatch) -> Log {
        let log = Log(Rc::new(Shared {
            state: RefCell::new(State {
                first,
                head: first,
                entries: VecDeque::new(),
                seed: 0,
                generation: 0,
                ended: Vec::new(),
                closed: false,
            }),
            wakers: RefCell::default(),
            work: Notify::new(),
            disk,
            quorum,
        }));
        tokio::task::spawn_local(write(Rc::downgrade(&log.0)));
        log
    }
    pub fn append(&self, offset: u64, bytes: &[u8]) -> Append {
        let mut state = self.0.state.borrow_mut();
        let expected = state.next();
        let refused = if state.closed {
            Some(Error::Closed)
        } else if offset != expected {
            Some(Error::OutOfOrder { offset, expected })
        } else {
            let previous_crc = state.last_crc();
            state.entries.push_back(Record {
                bytes: bytes.to_vec(),
                previous_crc,
                crc: crc(previous_crc, bytes),
            });
            self.0.work.notify_one();
            None
        };
        Append {
            log: self.clone(),
            offset,
            generation: state.generation,
            refused,
        }
    }
    pub fn next_offset(&self) -> u64 {
        self.0.state.borrow().next()
    }
    pub fn first_offset(&self) -> u64 {
        self.0.state.borrow().first
    }
    pub fn head(&self) -> u64 {
        self.0.state.borrow().head
    }
    pub fn cursor(&self, from: u64) -> Result<Cursor, Error> {
        let state = self.0.state.borrow();
        if state.closed {
            return Err(Error::Closed);
        }
        if from < state.first {
            return Err(Error::Trimmed { first: state.first });
        }
        if from > state.head {
            return Err(Error::OutOfRange { head: state.head });
        }
        Ok(Cursor {
            log: self.clone(),
            next: from,
        })
    }
    pub async fn truncate(&self, head: u64) -> Result<(), Error> {
        if let Some(commit) = self.0.quorum.get().filter(|commit| head <= *commit) {
            return Err(Error::BelowCommit { commit });
        }
        tokio::task::yield_now().await;
        let mut state = self.0.state.borrow_mut();
        if head > state.head {
            return Err(Error::OutOfRange { head: state.head });
        }
        let ended = state.head;
        let head = head.max(state.first);
        state.end_generation(ended, head);
        drop(state);
        self.0.wake();
        Ok(())
    }
    /// Empties the log, which goes on at `offset`, chained after `crc`.
    pub async fn reset(&self, offset: u64, crc: u32) -> Result<(), Error> {
        tokio::task::yield_now().await;
        let mut state = self.0.state.borrow_mut();
        let ended = state.head;
        state.ended.push(ended);
        state.generation += 1;
        state.entries.clear();
        (state.first, state.head, state.seed) = (offset, offset, crc);
        drop(state);
        self.0.wake();
        Ok(())
    }
    pub fn trim(&self, before: u64) {
        let mut state = self.0.state.borrow_mut();
        while state.first < before.min(state.head) {
            if let Some(gone) = state.entries.pop_front() {
                state.seed = gone.crc;
            }
            state.first += 1;
        }
    }
    pub async fn close(&self) {
        self.0.state.borrow_mut().closed = true;
        self.0.work.notify_one();
        self.0.wake();
    }
}

async fn write(shared: Weak<Shared>) {
    loop {
        let Some(log) = shared.upgrade() else { return };
        if log.state.borrow().closed {
            return;
        }
        let (end, generation, idle) = {
            let state = log.state.borrow();
            (state.next(), state.generation, state.next() == state.head)
        };
        if idle {
            log.work.notified().await;
            continue;
        }
        tokio::time::sleep(std::time::Duration::from_micros(100)).await;
        while log.disk.0.held.get() {
            log.disk.0.released.notified().await;
        }
        {
            let mut state = log.state.borrow_mut();
            if state.generation != generation {
                continue;
            }
            let failing = log.disk.0.failing.get();
            if failing > 0 {
                log.disk.0.failing.set(failing - 1);
                let head = state.head;
                state.end_generation(head, head);
            } else {
                state.head = end;
            }
        }
        log.wake();
    }
}

fn crc(previous: u32, bytes: &[u8]) -> u32 {
    bytes
        .iter()
        .fold(previous.rotate_left(5) ^ 0x9e37_79b9, |crc, byte| {
            crc.rotate_left(7).wrapping_mul(31) ^ u32::from(*byte)
        })
}

/// Resolves once its entry is durable, or never will be.
pub struct Append {
    log: Log,
    offset: u64,
    generation: u64,
    refused: Option<Error>,
}
impl Future for Append {
    type Output = Result<(), Error>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(refused) = &self.refused {
            return Poll::Ready(Err(refused.clone()));
        }
        let state = self.log.0.state.borrow();
        if self.generation != state.generation {
            let durable = self.offset < state.ended[self.generation as usize];
            return Poll::Ready(if durable {
                Ok(())
            } else {
                Err(Error::WriteFailed)
            });
        }
        if self.offset < state.head {
            return Poll::Ready(Ok(()));
        }
        if state.closed {
            return Poll::Ready(Err(Error::Closed));
        }
        self.log.0.wakers.borrow_mut().push(cx.waker().clone());
        Poll::Pending
    }
}

/// Reads the durable entries, and waits at the head.
pub struct Cursor {
    log: Log,
    next: u64,
}
impl Cursor {
    pub fn offset(&self) -> u64 {
        self.next
    }
    pub async fn next(&mut self) -> Result<Option<Entry>, Error> {
        poll_fn(|cx| {
            let state = self.log.0.state.borrow();
            if state.closed {
                return Poll::Ready(Ok(None));
            }
            if self.next < state.first {
                return Poll::Ready(Err(Error::Trimmed { first: state.first }));
            }
            if self.next > state.head {
                return Poll::Ready(Err(Error::OutOfRange { head: state.head }));
            }
            if self.next == state.head {
                self.log.0.wakers.borrow_mut().push(cx.waker().clone());
                return Poll::Pending;
            }
            let record = &state.entries[(self.next - state.first) as usize];
            let entry = Entry {
                offset: self.next,
                bytes: record.bytes.clone(),
                previous_crc: record.previous_crc,
            };
            self.next += 1;
            Poll::Ready(Ok(Some(entry)))
        })
        .await
    }
}
