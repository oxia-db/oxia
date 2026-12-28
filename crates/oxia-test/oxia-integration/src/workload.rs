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
use std::collections::BTreeMap;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use compio_sim::rand::{below, range};
use http::HeaderMap;
use oxia_error::{Code, Status};
use oxia_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{
    ShardAssignment, ShardAssignments, ShardAssignmentsRequest, Status as KvStatus,
    shard_assignment,
};
use oxia_rpc::client::ClientPool;
use oxia_rt::{sleep, timeout};

use crate::{Client, Cluster, History, join, join_all, wait_until};

#[cfg(test)]
#[path = "test/workload.rs"]
mod tests;

const ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";

/// How long a data server may take to give the assignments.
const ASSIGNMENTS_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a client waits between two puts of a key, in milliseconds.
const PAUSE_MILLIS: std::ops::Range<u64> = 50..500;

/// How long the last reads may take to find the leader of their shard.
const READ_LIMIT: Duration = Duration::from_secs(60);

/// Clients that put values in the keys of a namespace, one after the other, whatever happens to the cluster. They
/// know nothing of it but the assignments of the shards that the data servers give, as every client does: each put
/// goes to the leader of the shard that the hash of its key belongs to, and one that fails looks for the leader
/// again.
///
/// Each put has a value of its own, and is recorded with what the client heard of it: [`check`](Self::check) holds
/// what the cluster keeps in the end to it.
pub struct Workload<'c> {
    cluster: &'c Cluster,
    namespace: String,
    keys: Vec<Key>,
    history: RefCell<History>,
    /// As a data server gave them last.
    assignments: RefCell<Vec<ShardAssignment>>,
    /// By shard.
    clients: RefCell<BTreeMap<i64, Rc<Client<'c>>>>,
    pool: ClientPool,
    is_over: Cell<bool>,
}

struct Key {
    name: String,
    /// The puts that were made, and those that were acknowledged.
    puts: Cell<u64>,
    acked: Cell<u64>,
}

impl<'c> Workload<'c> {
    /// Clients of `namespace`, one for each of its `keys` keys, which don't write yet. The keys are spread evenly
    /// over the hashes: each of as many shards, or of half as many, has one.
    #[must_use]
    pub fn new(cluster: &'c Cluster, namespace: &str, keys: usize) -> Self {
        let part_of = |name: &str| (u64::from(xxh332(name.as_bytes())) * keys as u64) >> 32;
        let keys = (0..keys).map(|n| Key {
            name: (0..)
                .map(|i| format!("key-{n}-{i}"))
                .find(|name| part_of(name) == n as u64)
                .expect("some name has its hash there"),
            puts: Cell::default(),
            acked: Cell::default(),
        });
        Workload {
            cluster,
            namespace: namespace.to_owned(),
            keys: keys.collect(),
            history: RefCell::default(),
            assignments: RefCell::default(),
            clients: RefCell::default(),
            pool: ClientPool::new(None, None),
            is_over: Cell::default(),
        }
    }

    /// Writes for as long as `faults` lasts, and returns its output once the last puts have ended.
    pub async fn during<T>(&self, faults: impl Future<Output = T>) -> T {
        self.is_over.set(false);
        let writers = self.keys.iter();
        let writers = writers
            .map(|key| -> Pin<Box<dyn Future<Output = ()> + '_>> { Box::pin(self.write(key)) });
        let faults = async {
            let output = faults.await;
            self.is_over.set(true);
            output
        };
        join(faults, join_all(writers.collect())).await.0
    }

    async fn write(&self, key: &Key) {
        while !self.is_over.get() {
            sleep(Duration::from_millis(range(PAUSE_MILLIS))).await;
            let Some((client, leader)) = self.route(&key.name) else {
                self.look_up().await;
                continue;
            };
            let put = key.puts.get();
            key.puts.set(put + 1);
            let value = put.to_string();
            let written = client.write(leader, &key.name, value.as_bytes()).await;
            self.history
                .borrow_mut()
                .record(&key.name, value.as_bytes(), &written);
            if written.is_ok_and(|put| put.status == KvStatus::OK) {
                key.acked.set(key.acked.get() + 1);
            } else {
                self.look_up().await;
            }
        }
    }

    /// Waits until a put of each key that starts from here on is acknowledged: every shard takes writes.
    ///
    /// # Errors
    ///
    /// The keys whose puts still fail after `limit`.
    pub async fn wait_for_puts(&self, limit: Duration) -> Result<(), String> {
        // The one that is under way may have started before
        let last: Vec<_> = self.keys.iter().map(|key| key.acked.get() + 1).collect();
        let behind = || {
            let keys = self.keys.iter().zip(&last);
            let behind = keys.filter(|(key, last)| key.acked.get() <= **last);
            behind.map(|(key, _)| &key.name)
        };
        let waited = wait_until(limit, "the puts", async || behind().next().is_none()).await;
        waited.map_err(|_| {
            let behind: Vec<_> = behind().collect();
            format!("the puts of {behind:?} still fail after {limit:?}")
        })
    }

    /// Reads every key on the leader of its shard, once the faults are healed, and holds it to what the puts
    /// [allow](History::check).
    ///
    /// Returns each failure: a read that isn't allowed, or that fails; and a history with no acknowledged put, which
    /// checks nothing.
    pub async fn check(&self) -> Vec<String> {
        let mut failures = Vec::new();
        for key in &self.keys {
            let name = &key.name;
            let last_error = RefCell::new(Status::new(Code::Unavailable, "no leader"));
            let read = async {
                loop {
                    if let Some((client, leader)) = self.route(name) {
                        match client.check_get(leader, name).await {
                            Ok(read) => return read,
                            Err(status) => *last_error.borrow_mut() = status,
                        }
                    }
                    sleep(Duration::from_millis(100)).await;
                    self.look_up().await;
                }
            };
            match timeout(READ_LIMIT, read).await {
                Ok(read) => {
                    let checked = self.history.borrow().check(name, read.as_ref());
                    failures.extend(checked.err());
                }
                Err(_) => {
                    let status = last_error.borrow();
                    failures.push(format!("the final read of {name:?} fails with {status}"));
                }
            }
        }
        if self.history.borrow().counts().0 == 0 {
            failures.push(format!("no put of {:?} was acknowledged", self.namespace));
        }
        failures
    }

    /// How many puts were acknowledged.
    #[must_use]
    pub fn acked(&self) -> u64 {
        self.keys.iter().map(|key| key.acked.get()).sum()
    }

    /// The client of the shard of `key`, and the server that leads it, if the assignments have one.
    fn route(&self, key: &str) -> Option<(Rc<Client<'c>>, usize)> {
        let hash = xxh332(key.as_bytes());
        let assignments = self.assignments.borrow();
        let assignment = assignments.iter().find(|assignment| {
            let Some(shard_assignment::ShardBoundaries::Int32HashRange(range)) =
                &assignment.shard_boundaries
            else {
                return false;
            };
            (range.min_hash_inclusive..=range.max_hash_inclusive).contains(&hash)
        })?;
        let mut servers = 0..self.cluster.len();
        let leader = servers
            .find(|i| self.cluster.public_address(*i).as_bytes() == &assignment.leader[..])?;
        let shard = assignment.shard;
        let mut clients = self.clients.borrow_mut();
        let client = clients
            .entry(shard)
            .or_insert_with(|| Rc::new(Client::of_shard(self.cluster, shard)));
        Some((Rc::clone(client), leader))
    }

    /// Asks one of the data servers for the assignments. Those of one that the coordinator doesn't reach are old:
    /// the next look-up can ask another.
    async fn look_up(&self) {
        let server = below(self.cluster.len() as u64) as usize;
        let request = ShardAssignmentsRequest {
            namespace: self.namespace.clone().into(),
            ..ShardAssignmentsRequest::default()
        };
        let answer = async {
            let client = self.pool.connect(&self.cluster.public_address(server))?;
            let stream = client.open(ASSIGNMENTS, HeaderMap::new(), None).await?;
            stream.send_last_message(request.encode_to_bytes()).await?;
            stream.message().await
        };
        if let Ok(Ok(Some(answer))) = timeout(ASSIGNMENTS_TIMEOUT, answer).await {
            let mut answer = ShardAssignments::decode_from_slice(&answer).expect("the assignments");
            let namespace = answer.namespaces.remove(&self.namespace);
            let assignments = namespace.map(|namespace| namespace.assignments);
            self.assignments.replace(assignments.unwrap_or_default());
        }
    }
}

impl std::fmt::Debug for Workload<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Workload")
            .field("namespace", &self.namespace)
            .field("acked", &self.acked())
            .finish_non_exhaustive()
    }
}
