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
//! The calls that a data server serves on the slot of their shard
//! Scenarios of the races between the slots of one server
//! (docs/rust/3-routing.md §6): a shard must never run on two data slots.
//! Every call comes on a connection of its own, to a slot that the network
//! picks.

#![cfg(compio_sim)]

use std::cell::Cell;
use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use http::HeaderMap;
use oxia_error::{Code, Status};
use oxia_integration::{Cluster, join_all, scenario};
use oxia_proto::replication::{
    DeleteShardRequest, GetStatusRequest, GetStatusResponse, HandshakeRequest, NewTermRequest,
};
use oxia_rpc::client_pool::ClientPool;
use oxia_rpc::grpc::METADATA_INSTANCE_ID;

const INSTANCE: &str = "simulation";
const NAMESPACE: &str = "default";
const SLOTS: usize = 4;

/// Calls `method` of server 0 on a connection of its own.
async fn call(cluster: &Cluster, method: &str, request: &impl Message) -> Result<Vec<u8>, Status> {
    let instance = || HashMap::from([(METADATA_INSTANCE_ID.to_owned(), INSTANCE.to_owned())]);
    let pool = ClientPool::new(cluster.runtime(), None, Some(Rc::new(instance)));
    let connection = pool.replication_rpc(&cluster.internal_address(0))?;
    let method = format!("/replication.OxiaCoordination/{method}");
    let request = request.encode_to_bytes();
    let timeout = Some(Duration::from_secs(30));
    let answer = connection
        .invoke(&method, request, HeaderMap::new(), timeout)
        .await;
    pool.close();
    answer.map(|answer| answer.to_vec())
}

/// The answers of `count` calls of `make`, all at once.
async fn together<'f, T, F: Future<Output = T> + 'f>(count: usize, make: impl Fn() -> F) -> Vec<T> {
    let calls = (0..count).map(|_| Box::pin(make()) as Pin<Box<dyn Future<Output = T> + 'f>>);
    join_all(calls.collect()).await
}

async fn new_term(cluster: &Cluster, shard: i64, term: i64) -> Result<(), Status> {
    let request = NewTermRequest {
        namespace: NAMESPACE.into(),
        shard,
        term,
        ..NewTermRequest::default()
    };
    call(cluster, "NewTerm", &request).await.map(drop)
}

async fn status(cluster: &Cluster, shard: i64) -> Result<GetStatusResponse, Status> {
    let request = GetStatusRequest {
        shard,
        ..GetStatusRequest::default()
    };
    let answer = call(cluster, "GetStatus", &request).await?;
    Ok(GetStatusResponse::decode_from_slice(&answer).expect("the server's answer decodes"))
}

async fn started() -> Cluster {
    let cluster = Cluster::new(1, NonZeroUsize::new(SLOTS).expect("4 is not 0"));
    cluster.start(0).await.expect("the server starts");
    let request = HandshakeRequest {
        instance_id: INSTANCE.into(),
        ..HandshakeRequest::default()
    };
    call(&cluster, "Handshake", &request)
        .await
        .expect("the server binds");
    cluster
}

/// Fences `shard` in `term`, once the calls before have settled, and checks
/// that every connection finds the same shard, in that term if it took it: the
/// one slot that runs it.
async fn check_one_slot(cluster: &Cluster, shard: i64, term: i64) -> Vec<String> {
    let mut failures = Vec::new();
    cluster.runtime().sleep(Duration::from_secs(1)).await;
    let fenced = new_term(cluster, shard, term).await;
    if let Err(error) = &fenced
        && Race::of(error) == Race::Unexpected
    {
        failures.push(format!("shard {shard} can't be fenced: {error}"));
    }
    let answers = together(4 * SLOTS, || status(cluster, shard)).await;
    let first = &answers[0];
    for answer in &answers {
        let agrees = match (first, answer) {
            (Ok(first), Ok(answer)) => (first.term, first.status) == (answer.term, answer.status),
            (Err(first), Err(answer)) => first.code() == answer.code(),
            _ => false,
        };
        if !agrees {
            failures.push(format!("shard {shard} answers {first:?} and {answer:?}"));
        }
    }
    if fenced.is_ok() && !first.as_ref().is_ok_and(|first| first.term == term) {
        failures.push(format!("shard {shard} answers {first:?}, not {term}"));
    }
    failures
}

/// The first calls for a shard come to every slot at once: one slot makes it.
#[test]
fn test_first_calls_for_a_shard_on_every_slot() {
    scenario(
        "test_first_calls_for_a_shard_on_every_slot",
        |_| async move {
            let cluster = started().await;
            let mut failures = Vec::new();
            for shard in 0..4 {
                for answer in together(4 * SLOTS, || new_term(&cluster, shard, 1)).await {
                    // The same term again is fine for a shard that has no role
                    if let Err(error) = answer
                        && Race::of(&error) == Race::Unexpected
                    {
                        failures.push(format!("shard {shard}: {error}"));
                    }
                }
                failures.extend(check_one_slot(&cluster, shard, 2).await);
            }
            failures
        },
    );
}

/// `DeleteShard` against `NewTerm` and `GetStatus` of the same shards, from
/// connections to every slot.
#[test]
fn test_a_shard_is_deleted_as_calls_open_it() {
    scenario(
        "test_a_shard_is_deleted_as_calls_open_it",
        |runtime| async move {
            const SHARDS: i64 = 2;
            let cluster = started().await;
            let terms = Cell::new(0);
            let caller = async || {
                let mut failures = Vec::new();
                for _ in 0..12 {
                    let shard = i64::from(runtime.random_below(2) == 1);
                    let term = terms.get() + 1;
                    let answer = match runtime.random_below(3) {
                        0 => {
                            terms.set(term);
                            new_term(&cluster, shard, term).await
                        }
                        1 => {
                            let request = DeleteShardRequest {
                                namespace: NAMESPACE.into(),
                                shard,
                                term,
                                ..DeleteShardRequest::default()
                            };
                            call(&cluster, "DeleteShard", &request).await.map(drop)
                        }
                        _ => status(&cluster, shard).await.map(drop),
                    };
                    if let Err(error) = answer
                        && Race::of(&error) == Race::Unexpected
                    {
                        failures.push(format!("shard {shard}: {error}"));
                    }
                }
                failures
            };
            let mut failures: Vec<_> = together(8, &caller).await.into_iter().flatten().collect();
            for shard in 0..SHARDS {
                failures.extend(check_one_slot(&cluster, shard, terms.get() + 10).await);
            }
            failures
        },
    );
}

/// What the error of a call that races says.
#[derive(Debug, PartialEq, Eq)]
enum Race {
    /// Another call came first, or the shard moves: the coordinator tries
    /// again.
    Lost,
    Unexpected,
}

impl Race {
    fn of(error: &Status) -> Self {
        // `ErrNodeIsNotMember`, `ErrNodeIsNotLeader`, `ErrInvalidTerm`,
        // `ErrInvalidStatus`, `ErrResourceUnavailable`
        let raced = [
            Code::Aborted,
            Code::FailedPrecondition,
            Code::Unavailable,
            Code::NotFound,
        ];
        // roble frees the lock of a database a little after its close returns
        // (see the allowlist of the simulation): the open or the delete that
        // comes then fails, and can leave a store without its marker, or a
        // shard that refuses its next terms. A server of one data slot does
        // the same
        let closing = [
            "already open elsewhere",
            "no key encoding marker",
            "unknown key encoding \"\"",
            "No such file or directory",
        ]
        .iter()
        .any(|known| error.message().contains(known));
        if raced.contains(&error.code()) || closing {
            Race::Lost
        } else {
            Race::Unexpected
        }
    }
}
