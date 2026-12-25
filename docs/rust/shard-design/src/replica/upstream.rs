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

use std::cell::Cell;
use std::collections::VecDeque;
use std::rc::Rc;

use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};
use crate::fanwal::{self, Log};
use crate::log::{NO_TERM, ShardLog, Watches};
use crate::oxia_async::{Resolver, Tasks};
use crate::rpc::{Ack, Append, ReplicateReceiver};

/// Follower ← leader: appends what the leader sends, acks what is durable, and
/// moves the commit offset.
pub struct Upstream {
    tasks: Tasks,
}
impl Upstream {
    /// Serves one stream of the leader of `term`. `ended` gets the status that
    /// the stream ends with.
    pub async fn new(
        ctx: CancellationToken,
        term: i64,
        log: Log,
        watches: Watches,
        advertised: Rc<Cell<i64>>,
        receiver: ReplicateReceiver,
        ended: Resolver<Result<()>>,
    ) -> Result<Upstream> {
        let tasks = Tasks::new(ctx);
        let ctx = tasks.ctx().clone();
        tasks.spawn(async move {
            let mut stream = Stream {
                term,
                log,
                watches,
                advertised,
                in_flight: VecDeque::new(),
            };
            let status = stream.serve(&ctx, receiver).await;
            stream.settle().await;
            ended.resolve(status);
        });
        Ok(Upstream { tasks })
    }

    pub async fn close(self) {
        self.tasks.close().await;
    }
}

struct Stream {
    term: i64,
    log: Log,
    watches: Watches,
    /// The highest commit offset that the leader sent. It can be past what this
    /// member holds.
    advertised: Rc<Cell<i64>>,
    in_flight: VecDeque<(i64, fanwal::Append)>,
}

impl Stream {
    async fn serve(&mut self, ctx: &CancellationToken, receiver: ReplicateReceiver) -> Result<()> {
        let ReplicateReceiver {
            mut requests,
            replies,
        } = receiver;
        loop {
            let ack = tokio::select! { biased;
                () = ctx.cancelled() => return Err(Error::Canceled),
                (offset, durable) = oldest(&mut self.in_flight) => {
                    self.in_flight.pop_front();
                    // The log dropped it, and every entry after it: the leader sends
                    // them again on its next stream
                    durable?;
                    Some(offset)
                }
                request = requests.recv() => match request {
                    Some(request) => self.append(request).await?,
                    None => return Ok(()),
                },
            };
            self.commit();
            if let Some(offset) = ack {
                // The leader may read no more acks
                tokio::select! { biased;
                    () = ctx.cancelled() => return Err(Error::Canceled),
                    sent = replies.send(Ok(Ack { offset })) => sent.map_err(|_| Error::Canceled)?,
                }
            }
        }
    }

    /// Appends the entry of `request`, if it has one. Returns the ack of an entry
    /// that the log holds already.
    async fn append(&mut self, request: Append) -> Result<Option<i64>> {
        if request.term != NO_TERM && request.term != self.term {
            return Err(Error::InvalidTerm {
                term: request.term,
                current: self.term,
            });
        }
        self.advertised
            .set(request.commit_offset.max(self.advertised.get()));
        let Some(entry) = request.entry else {
            return Ok(None);
        };
        if self.log.holds_none() && self.in_flight.is_empty() && self.log.next() == entry.offset {
            // The first entry after a snapshot: only the leader knows the CRC that
            // it is chained after
            self.log
                .reset(entry.offset as u64, request.previous_entry_crc)
                .await?;
        }
        let next = self.log.next();
        if entry.offset > next {
            return Err(Error::Gap {
                offset: entry.offset,
                next,
            });
        }
        if entry.offset < next {
            let durable_offset = self.log.durable_offset();
            return Ok((entry.offset <= durable_offset).then_some(durable_offset));
        }
        self.in_flight
            .push_back((entry.offset, self.log.append_entry(&entry)));
        Ok(None)
    }

    /// An entry is committed here once it is committed there, and durable here.
    fn commit(&self) {
        self.watches
            .set_commit(self.advertised.get().min(self.log.durable_offset()));
    }

    /// Waits for the entries in flight, so that the head of the log is final.
    async fn settle(&mut self) {
        while let Some((_, append)) = self.in_flight.pop_front() {
            let _ = append.await;
        }
        self.commit();
    }
}

async fn oldest(
    in_flight: &mut VecDeque<(i64, fanwal::Append)>,
) -> (i64, Result<(), fanwal::Error>) {
    match in_flight.front_mut() {
        Some((offset, append)) => (*offset, append.await),
        None => std::future::pending().await,
    }
}
