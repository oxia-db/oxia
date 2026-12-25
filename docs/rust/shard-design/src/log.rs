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

//! A shard's view of its fanwal log: `LogEntry`s, and offsets that are `i64`,
//! -1 for none, as on the wire.
use crate::error::Result;
use crate::fanwal::{self, Append, CommitSubscription, CommitWatch, Cursor, Log};

pub const NO_OFFSET: i64 = -1;
pub const NO_TERM: i64 = -1;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct EntryId {
    pub term: i64,
    pub offset: i64,
}
pub const NO_ENTRY: EntryId = EntryId {
    term: NO_TERM,
    offset: NO_OFFSET,
};

#[derive(Clone, Debug, PartialEq)]
pub struct LogEntry {
    pub term: i64,
    pub offset: i64,
    pub value: Vec<u8>,
}
impl LogEntry {
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = self.term.to_le_bytes().to_vec();
        bytes.extend(self.offset.to_le_bytes());
        bytes.extend(&self.value);
        bytes
    }
    pub fn decode(bytes: &[u8]) -> Self {
        let number = |at: usize| i64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        LogEntry {
            term: number(0),
            offset: number(8),
            value: bytes[16..].to_vec(),
        }
    }
}

/// The two offsets that a log reads and its shard moves. Both only go forward.
#[derive(Clone)]
pub struct Watches {
    /// Committed, and durable here: the log never drops an entry up to it.
    commit: CommitWatch,
    /// Applied to the database: the log trims up to it.
    applied: CommitWatch,
}
impl Watches {
    pub fn at(offset: i64) -> Self {
        let watch = || CommitWatch::new(u64::try_from(offset).ok());
        Watches {
            commit: watch(),
            applied: watch(),
        }
    }
    pub fn commit_watch(&self) -> &CommitWatch {
        &self.commit
    }
    pub fn commit_offset(&self) -> i64 {
        to_i64(self.commit.get())
    }
    pub fn applied_offset(&self) -> i64 {
        to_i64(self.applied.get())
    }
    pub fn set_commit(&self, offset: i64) {
        if let Ok(offset) = u64::try_from(offset) {
            self.commit.set(offset);
        }
    }
    pub fn set_applied(&self, offset: i64) {
        if let Ok(offset) = u64::try_from(offset) {
            self.applied.set(offset);
        }
    }
    /// For a task that waits for the commit offset, and never moves it.
    pub fn subscribe(&self) -> CommitSubscription {
        self.commit.subscribe()
    }
}

pub fn to_i64(offset: Option<u64>) -> i64 {
    offset.map_or(NO_OFFSET, |offset| offset as i64)
}

#[allow(async_fn_in_trait)]
pub trait ShardLog {
    /// The last durable entry, or -1.
    fn durable_offset(&self) -> i64;
    /// The offset that the next append must have.
    fn next(&self) -> i64;
    fn first(&self) -> i64;
    fn holds_none(&self) -> bool;
    fn append_entry(&self, entry: &LogEntry) -> Append;
    fn cursor_after(&self, offset: i64) -> Result<Cursor, fanwal::Error>;
    async fn entry_id(&self, offset: i64) -> Result<EntryId, fanwal::Error>;
    async fn last_entry_id(&self) -> Result<EntryId, fanwal::Error>;
    async fn last_entry_of_term(&self, term: i64) -> Result<EntryId, fanwal::Error>;
    async fn truncate_after(&self, offset: i64) -> Result<(), fanwal::Error>;
}
impl ShardLog for Log {
    fn durable_offset(&self) -> i64 {
        if self.holds_none() {
            NO_OFFSET
        } else {
            self.head() as i64 - 1
        }
    }
    fn next(&self) -> i64 {
        self.next_offset() as i64
    }
    fn first(&self) -> i64 {
        self.first_offset() as i64
    }
    fn holds_none(&self) -> bool {
        self.first_offset() >= self.head()
    }
    fn append_entry(&self, entry: &LogEntry) -> Append {
        self.append(entry.offset as u64, &entry.encode())
    }
    fn cursor_after(&self, offset: i64) -> Result<Cursor, fanwal::Error> {
        self.cursor((offset + 1) as u64)
    }
    async fn entry_id(&self, offset: i64) -> Result<EntryId, fanwal::Error> {
        let entry = self.cursor(offset as u64)?.next().await?;
        let entry = LogEntry::decode(&entry.ok_or(fanwal::Error::Closed)?.bytes);
        Ok(EntryId {
            term: entry.term,
            offset,
        })
    }
    async fn last_entry_id(&self) -> Result<EntryId, fanwal::Error> {
        match self.durable_offset() {
            NO_OFFSET => Ok(NO_ENTRY),
            last => self.entry_id(last).await,
        }
    }
    async fn last_entry_of_term(&self, term: i64) -> Result<EntryId, fanwal::Error> {
        // The first entry past `term` is in [low, high]: high when none is
        let (first, mut low, mut high) = (self.first(), self.first(), self.head() as i64);
        while low < high {
            let middle = low + (high - low) / 2;
            if self.entry_id(middle).await?.term <= term {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        if low == first {
            return Ok(NO_ENTRY);
        }
        self.entry_id(low - 1).await
    }
    async fn truncate_after(&self, offset: i64) -> Result<(), fanwal::Error> {
        self.truncate((offset + 1) as u64).await
    }
}
