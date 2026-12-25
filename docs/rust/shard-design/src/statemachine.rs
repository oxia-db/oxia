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

//! The database of a shard, as a map in memory.
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

use crate::error::{Error, Result};
use crate::log::{LogEntry, NO_OFFSET, NO_TERM};

/// What a leader appends: the request of a client, or one of its own.
#[derive(Clone, Debug)]
pub enum Proposal {
    NoOp,
    Put {
        key: String,
        value: String,
        /// Rejects the put unless the record is at this version.
        expected: Option<i64>,
    },
}
impl Proposal {
    pub fn put(key: &str, value: &str) -> Self {
        Proposal::Put {
            key: key.into(),
            value: value.into(),
            expected: None,
        }
    }
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Proposal::NoOp => b"noop".to_vec(),
            Proposal::Put {
                key,
                value,
                expected,
            } => format!("put {key} {value} {}", expected.unwrap_or(-2)).into_bytes(),
        }
    }
}

/// What applying an entry returned.
#[derive(Clone, Debug, PartialEq)]
pub enum ApplyResponse {
    Applied {
        version: i64,
    },
    /// The request failed its checks: it changed nothing, and its entry is
    /// applied all the same.
    Rejected,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Snapshot {
    pub term: i64,
    pub applied_offset: i64,
    pub records: BTreeMap<String, (String, i64)>,
}

/// A cheap clone: the Local's task writes, the roles and the Downstreams read.
#[derive(Clone)]
pub struct StateMachine(Rc<Inner>);
struct Inner {
    db: RefCell<Snapshot>,
    /// The streams that clients opened: ended when this member can't lead
    /// without closing them.
    streams: RefCell<CancellationToken>,
    /// Who reads: `close` waits for them.
    readers: TaskTracker,
    pub failing: Cell<usize>,
    slow: Cell<Duration>,
    started: Cell<usize>,
    finished: Cell<usize>,
}
impl StateMachine {
    pub fn open(snapshot: Option<Snapshot>) -> Self {
        let empty = Snapshot {
            term: NO_TERM,
            applied_offset: NO_OFFSET,
            records: BTreeMap::new(),
        };
        StateMachine(Rc::new(Inner {
            db: RefCell::new(snapshot.unwrap_or(empty)),
            streams: RefCell::default(),
            readers: TaskTracker::new(),
            failing: Cell::new(0),
            slow: Cell::default(),
            started: Cell::new(0),
            finished: Cell::new(0),
        }))
    }
    pub fn term(&self) -> i64 {
        self.0.db.borrow().term
    }
    pub fn applied_offset(&self) -> i64 {
        self.0.db.borrow().applied_offset
    }
    pub async fn update_term(&self, term: i64) -> Result<()> {
        tokio::task::yield_now().await;
        self.0.db.borrow_mut().term = term;
        Ok(())
    }
    pub fn get(&self, key: &str) -> Option<String> {
        self.0
            .db
            .borrow()
            .records
            .get(key)
            .map(|(value, _)| value.clone())
    }
    /// Keeps the database open while a read goes on.
    pub fn reading(&self) -> TaskTrackerToken {
        self.0.readers.token()
    }
    /// Runs a client's stream until it ends, or this member stops leading for
    /// good.
    pub async fn until_ended<T>(&self, stream: impl Future<Output = T>) -> Result<T> {
        let ended = self.0.streams.borrow().clone();
        tokio::select! { biased;
            () = ended.cancelled() => Err(Error::NotLeader),
            value = stream => Ok(value),
        }
    }
    pub fn end_streams(&self) {
        self.0.streams.replace(CancellationToken::new()).cancel();
    }
    pub async fn snapshot(&self) -> Snapshot {
        tokio::task::yield_now().await;
        self.0.db.borrow().clone()
    }
    pub fn fail_next_apply(&self) {
        self.0.failing.set(self.0.failing.get() + 1);
    }
    pub fn make_applies_take(&self, time: Duration) {
        self.0.slow.set(time);
    }
    /// How many applies started, and how many went to their end.
    pub fn applies(&self) -> (usize, usize) {
        (self.0.started.get(), self.0.finished.get())
    }
    pub async fn apply(&self, entry: &LogEntry) -> Result<ApplyResponse> {
        self.0.started.set(self.0.started.get() + 1);
        tokio::time::sleep(self.0.slow.get()).await;
        let response = self.apply_entry(entry).await;
        self.0.finished.set(self.0.finished.get() + 1);
        response
    }
    async fn apply_entry(&self, entry: &LogEntry) -> Result<ApplyResponse> {
        tokio::task::yield_now().await;
        let failing = self.0.failing.get();
        if failing > 0 {
            self.0.failing.set(failing - 1);
            return Err(Error::Apply);
        }
        let mut db = self.0.db.borrow_mut();
        assert_eq!(
            entry.offset,
            db.applied_offset + 1,
            "applied in order, once"
        );
        db.applied_offset = entry.offset;
        let text = String::from_utf8(entry.value.clone()).unwrap();
        let words: Vec<_> = text.split(' ').collect();
        let ["put", key, value, expected] = words[..] else {
            return Ok(ApplyResponse::Applied { version: 0 });
        };
        let version = db.records.get(key).map_or(-1, |(_, version)| *version);
        let expected: i64 = expected.parse().unwrap();
        if expected != -2 && expected != version {
            return Ok(ApplyResponse::Rejected);
        }
        db.records.insert(key.into(), (value.into(), version + 1));
        Ok(ApplyResponse::Applied {
            version: version + 1,
        })
    }
    pub async fn close(&self) {
        self.end_streams();
        self.0.readers.close();
        self.0.readers.wait().await;
    }
}
