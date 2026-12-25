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

//! The calls between members: in the server, gRPC; here, in the process.
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use tokio::sync::mpsc;

use crate::error::{Error, Result};
use crate::log::{EntryId, LogEntry};
use crate::shard::ShardHandle;
use crate::statemachine::Snapshot;

pub struct Append {
    pub term: i64,
    pub entry: Option<LogEntry>,
    pub commit_offset: i64,
    pub previous_entry_crc: u32,
}
#[derive(Clone, Copy, Debug)]
pub struct Ack {
    pub offset: i64,
}
/// The follower's side of a `Replicate` call.
pub struct ReplicateReceiver {
    pub requests: mpsc::Receiver<Append>,
    pub replies: mpsc::Sender<Result<Ack>>,
}
/// The leader's side.
pub struct ReplicateSender {
    requests: mpsc::Sender<Append>,
    replies: RefCell<mpsc::Receiver<Result<Ack>>>,
}
impl ReplicateSender {
    pub async fn send(&self, append: Append) -> Result<()> {
        self.requests
            .send(append)
            .await
            .map_err(|_| Error::Unavailable)
    }
    #[allow(clippy::await_holding_refcell_ref)]
    pub async fn recv(&self) -> Result<Ack> {
        self.replies
            .borrow_mut()
            .recv()
            .await
            .unwrap_or(Err(Error::Unavailable))
    }
}

/// How a leader reaches the other members, by their address.
#[derive(Default)]
pub struct Rpc {
    members: RefCell<HashMap<String, Rc<ShardHandle>>>,
    down: RefCell<HashSet<String>>,
    pub snapshots_sent: RefCell<Vec<String>>,
}
impl Rpc {
    pub fn join(&self, member: &str, shard: Rc<ShardHandle>) {
        self.members.borrow_mut().insert(member.into(), shard);
    }
    pub fn take_down(&self, member: &str) {
        self.down.borrow_mut().insert(member.into());
    }
    pub fn bring_back(&self, member: &str) {
        self.down.borrow_mut().remove(member);
    }
    fn reach(&self, member: &str) -> Result<Rc<ShardHandle>> {
        if self.down.borrow().contains(member) {
            return Err(Error::Unavailable);
        }
        self.members
            .borrow()
            .get(member)
            .cloned()
            .ok_or(Error::Unavailable)
    }
    pub async fn truncate(&self, member: &str, term: i64, head: EntryId) -> Result<EntryId> {
        self.reach(member)?.truncate(term, head).await
    }
    pub async fn replicate(&self, member: &str, term: i64) -> Result<ReplicateSender> {
        let shard = self.reach(member)?;
        let (requests, received) = mpsc::channel(64);
        let (replies, acks) = mpsc::channel(64);
        let status = replies.clone();
        tokio::task::spawn_local(async move {
            let receiver = ReplicateReceiver {
                requests: received,
                replies,
            };
            if let Err(error) = shard.replicate(term, receiver).await {
                let _ = status.send(Err(error)).await;
            }
        });
        Ok(ReplicateSender {
            requests,
            replies: RefCell::new(acks),
        })
    }
    pub async fn send_snapshot(&self, member: &str, term: i64, snapshot: Snapshot) -> Result<i64> {
        let shard = self.reach(member)?;
        self.snapshots_sent.borrow_mut().push(member.into());
        shard.install_snapshot(term, snapshot).await
    }
}
