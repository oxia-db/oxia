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

//! Scenarios of the races between the slots of one server
//! (docs/rust/3-routing.md §6): a shard must never run on two data slots.
//! Every call comes on a connection of its own, to a slot that the network
//! picks.

#![cfg(compio_sim)]

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use buffa::Message;
use http::HeaderMap;
use oxia_error::{Code, ProtocolError, Status};
use oxia_integration::{Cluster, join, join_all, scenario};
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, NamespaceShardsAssignment, PutRequest, ReadRequest, ReadResponse, ShardAssignment,
    ShardAssignments, Status as KvStatus, WriteRequest, WriteResponse,
};
use oxia_proto::replication::{
    BecomeLeaderRequest, DeleteShardRequest, EntryId, GetStatusRequest, GetStatusResponse,
    HandshakeRequest, NewTermRequest, ServingStatus,
};
use oxia_rpc::client::ClientPool;
use oxia_rpc::headers::METADATA_INSTANCE_ID;

const INSTANCE: &str = "simulation";
const NAMESPACE: &str = "default";
const SLOTS: usize = 4;

/// Calls `method` of server 0 on a connection of its own.
async fn call(cluster: &Cluster, method: &str, request: &impl Message) -> Result<Vec<u8>, Status> {
    let instance = || vec![(METADATA_INSTANCE_ID, INSTANCE.to_owned())];
    let pool = ClientPool::new(None, Some(Rc::new(instance)));
    let client = pool.client(&cluster.internal_address(0))?;
    let method = format!("/replication.OxiaCoordination/{method}");
    let request = request.encode_to_bytes();
    let timeout = Some(Duration::from_secs(30));
    let answer = client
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
    bind(&cluster).await;
    cluster
}

/// Binds server 0 to [`INSTANCE`].
async fn bind(cluster: &Cluster) {
    let request = HandshakeRequest {
        instance_id: INSTANCE.into(),
        ..HandshakeRequest::default()
    };
    call(cluster, "Handshake", &request)
        .await
        .expect("the server binds");
}

/// Fences `shard` in `term`, once the calls before have settled, and checks
/// that every connection finds the same shard, in that term if it took it: the
/// one slot that runs it.
async fn check_one_slot(cluster: &Cluster, shard: i64, term: i64) -> Vec<String> {
    let mut failures = Vec::new();
    oxia_rt::sleep(Duration::from_secs(1)).await;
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
        || async move {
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
    scenario("test_a_shard_is_deleted_as_calls_open_it", || async move {
        const SHARDS: i64 = 2;
        let cluster = started().await;
        let terms = Cell::new(0);
        let caller = async || {
            let mut failures = Vec::new();
            for _ in 0..12 {
                let shard = i64::from(compio_sim::rand::below(2) == 1);
                let term = terms.get() + 1;
                let answer = match compio_sim::rand::below(3) {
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
    });
}

/// The data slots of the server whose one slot fails: the other one runs changes too.
const FAILING_SLOTS: usize = 2;

/// A slot fails, as by a bug, at any time of the changes of the other shards: the election of one waits for a member
/// that is gone, and the others lead one term after the other. The process goes on for a moment, until it is killed: that
/// cuts the changes, and not the slot that failed. The server starts again on what they left: every shard leads a new
/// term, and has all the writes that it acknowledged.
#[test]
fn test_a_slot_fails_in_the_middle_of_a_change() {
    scenario(
        "test_a_slot_fails_in_the_middle_of_a_change",
        || async move {
            const WAITING: i64 = 0;
            const MOVING: [i64; 4] = [1, 2, 3, 4];
            const NEW: i64 = 5;
            let cluster = Cluster::new(1, NonZeroUsize::new(FAILING_SLOTS).expect("2 is not 0"));
            cluster.start(0).await.expect("the server starts");
            bind(&cluster).await;

            let acknowledged = RefCell::new(Vec::new());
            let write = async |shard: i64, term: i64| {
                for n in 0..3 {
                    let key = format!("{shard}-{term}-{n}");
                    if put(&cluster, shard, &key).await.is_err() {
                        return;
                    }
                    acknowledged.borrow_mut().push((shard, key));
                }
            };
            let lead = async |shard: i64, term: i64, others: &[&str]| {
                new_term(&cluster, shard, term).await?;
                let empty = EntryId {
                    term: -1,
                    offset: -1,
                    ..EntryId::default()
                };
                let request = BecomeLeaderRequest {
                    namespace: NAMESPACE.into(),
                    shard,
                    term,
                    replication_factor: 1 + others.len() as u32,
                    follower_maps: others
                        .iter()
                        .map(|&name| (name.to_owned(), empty.clone()))
                        .collect(),
                    ..BecomeLeaderRequest::default()
                };
                call(&cluster, "BecomeLeader", &request).await.map(drop)
            };
            push_assignments(&cluster, WAITING).await;
            for shard in [WAITING].into_iter().chain(MOVING) {
                lead(shard, 1, &[]).await.expect("the shard leads");
                write(shard, 1).await;
            }

            let is_over = Cell::new(false);
            let moving = async |shard: i64| {
                for term in 2.. {
                    if is_over.get() {
                        return term;
                    }
                    if lead(shard, term, &[]).await.is_ok() {
                        write(shard, term).await;
                    }
                }
                unreachable!("the terms don't end")
            };
            let failing = async {
                oxia_rt::sleep(Duration::from_millis(compio_sim::rand::below(100))).await;
                cluster.fail_a_slot(0);
                let failed = new_term(&cluster, NEW, 1).await;
                failed.expect_err("a slot that fails doesn't answer");
                // A binary ends at once
                oxia_rt::sleep(Duration::from_millis(compio_sim::rand::below(20))).await;
                cluster.kill(0);
                is_over.set(true);
            };
            // No machine has this address
            let gone = ["10.255.255.1:6649"];
            // It leads with nothing to commit, and then has an entry that nobody commits
            lead(WAITING, 2, &gone).await.expect("the shard leads");
            let waiting = async {
                let electing = async {
                    oxia_rt::sleep(Duration::from_millis(10)).await;
                    lead(WAITING, 3, &gone).await
                };
                let (written, elected) =
                    join(put(&cluster, WAITING, "uncommitted"), electing).await;
                written.expect_err("it has no majority");
                elected
            };
            let movings = MOVING
                .map(|shard| Box::pin(moving(shard)) as Pin<Box<dyn Future<Output = i64> + '_>>);
            let (elected, (terms, ())) =
                join(waiting, join(join_all(movings.into()), failing)).await;
            elected.expect_err("it waits for the other member");

            let mut failures = Vec::new();
            if let Err(error) = cluster.start(0).await {
                return vec![format!("the server doesn't start again: {error}")];
            }
            push_assignments(&cluster, WAITING).await;
            for (shard, term) in [(WAITING, 4), (NEW, 2)]
                .into_iter()
                .chain(MOVING.into_iter().zip(terms))
            {
                if let Err(error) = lead(shard, term, &[]).await {
                    failures.push(format!("shard {shard} can't lead {term}: {error}"));
                }
            }
            for (shard, key) in acknowledged.take() {
                match get(&cluster, shard, &key).await {
                    Ok(true) => {}
                    lost => failures.push(format!("{key} was acknowledged, and is {lost:?}")),
                }
            }
            failures
        },
    );
}

/// How long a call may take, in simulated time: far longer than any does.
const LIMIT: Duration = Duration::from_secs(30);

const PUBLIC: &str = "/io.oxia.proto.v1.OxiaClient";

/// The calls of the clients that came whole while the shard was led, and while it was deleted, over all
/// the seeds.
static WHILE_LED: AtomicUsize = AtomicUsize::new(0);
static WHILE_DELETED: AtomicUsize = AtomicUsize::new(0);

/// What the coordinator has made of the shard, as far as it knows: it changes before a call that ends the
/// state, and after one that starts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// It leads this term.
    Led(i64),
    /// It was deleted since this term, and nothing makes it again.
    Deleted(i64),
    /// It is on its way from one to the other.
    Moving,
}

/// Clients write to a shard and read it, on connections to every slot, as the coordinator has it lead,
/// deletes it and has it lead again. The shard keeps its slot through all of that.
///
/// While the shard leads, every call for it goes through, whichever slot takes it, and every slot says
/// that it leads that term. So a shard that were open on two slots, or that moved, would show here: the
/// calls that come to the other one hear of no leader, or of another term, or don't find what was
/// written.
#[test]
fn test_clients_call_a_shard_that_is_deleted_and_made_again() {
    scenario(
        "test_clients_call_a_shard_that_is_deleted_and_made_again",
        || async move {
            const SHARD: i64 = 7;
            let cluster = started().await;
            push_assignments(&cluster, SHARD).await;
            let stage = Cell::new(Stage::Moving);
            let is_over = Cell::new(false);
            let coordinate = async {
                let failures = lead_and_delete(&cluster, SHARD, &stage).await;
                is_over.set(true);
                failures
            };
            let clients = together(6, || call_as_a_client(&cluster, SHARD, &stage, &is_over));
            let (mut failures, called) = join(coordinate, clients).await;
            failures.extend(called.into_iter().flatten());
            failures
        },
    );
    let (led, deleted) = (
        WHILE_LED.load(Ordering::Relaxed),
        WHILE_DELETED.load(Ordering::Relaxed),
    );
    println!("{led} calls while the shard was led, {deleted} while it was deleted");
    assert!(led > 0 && deleted > 0, "{led} led, {deleted} deleted");
}

/// How long the coordinator tries a call again that lost a race, in simulated time: far longer than it
/// takes.
const RETRIES: Duration = Duration::from_secs(60);

/// Has `shard` lead, and deletes it, some times.
async fn lead_and_delete(cluster: &Cluster, shard: i64, stage: &Cell<Stage>) -> Vec<String> {
    let mut failures = Vec::new();
    let pause = async || {
        let wait = Duration::from_millis(compio_sim::rand::below(100));
        oxia_rt::sleep(wait).await;
    };
    let mut term = 0;
    for _ in 0..6 {
        // The disk may still have the files of the last one, for a moment ([`Race::of`])
        let until = Instant::now() + RETRIES;
        loop {
            term += 1;
            let led = async {
                new_term(cluster, shard, term).await?;
                let request = BecomeLeaderRequest {
                    namespace: NAMESPACE.into(),
                    shard,
                    term,
                    replication_factor: 1,
                    ..BecomeLeaderRequest::default()
                };
                call(cluster, "BecomeLeader", &request).await.map(drop)
            };
            match led.await {
                Ok(()) => break,
                Err(error) if Race::of(&error) == Race::Lost && Instant::now() < until => {
                    pause().await;
                }
                Err(error) => {
                    failures.push(format!("shard {shard} can't lead {term}: {error}"));
                    return failures;
                }
            }
        }
        stage.set(Stage::Led(term));
        pause().await;
        for answer in together(2 * SLOTS, || status(cluster, shard)).await {
            let leads = answer.as_ref().is_ok_and(|status| {
                status.term == term && status.status.as_known() == Some(ServingStatus::LEADER)
            });
            if !leads {
                failures.push(format!(
                    "shard {shard} leads {term}, and answers {answer:?}"
                ));
            }
        }

        stage.set(Stage::Moving);
        let until = Instant::now() + RETRIES;
        loop {
            let request = DeleteShardRequest {
                namespace: NAMESPACE.into(),
                shard,
                term,
                ..DeleteShardRequest::default()
            };
            match call(cluster, "DeleteShard", &request).await {
                Ok(_) => break,
                Err(error) if Race::of(&error) == Race::Lost && Instant::now() < until => {
                    pause().await;
                }
                Err(error) => {
                    failures.push(format!("shard {shard} can't be deleted: {error}"));
                    return failures;
                }
            }
        }
        stage.set(Stage::Deleted(term));
        pause().await;
        stage.set(Stage::Moving);
    }
    failures
}

/// Writes to `shard`, and reads what it wrote, until the test `is_over`, or a check fails.
async fn call_as_a_client(
    cluster: &Cluster,
    shard: i64,
    stage: &Cell<Stage>,
    is_over: &Cell<bool>,
) -> Vec<String> {
    let mut failures = Vec::new();
    // The last key that was written whole in a term, with that term
    let mut written: Option<(String, i64)> = None;
    while !is_over.get() && failures.is_empty() {
        let key = format!("k{}", compio_sim::rand::below(u64::MAX));
        let before = stage.get();
        let put = put(cluster, shard, &key).await;
        check_answer("a write", &put, before, stage.get(), &mut failures);
        if let (Ok(()), Stage::Led(term)) = (&put, before)
            && stage.get() == before
        {
            written = Some((key, term));
        }

        if let Some((key, term)) = &written {
            let before = stage.get();
            let got = get(cluster, shard, key).await;
            check_answer("a read", &got, before, stage.get(), &mut failures);
            if let (Ok(found), Stage::Led(now)) = (got, before)
                && stage.get() == before
                && found != (now == *term)
            {
                let found = if found { "is" } else { "isn't" };
                failures.push(format!(
                    "{key}, of term {term}, {found} there in term {now}"
                ));
            }
        }
        oxia_rt::sleep(Duration::from_millis(compio_sim::rand::below(20))).await;
    }
    failures
}

/// Checks the status of `call`, which a client made while the shard went from `before` to `after`.
fn check_answer<T>(
    call: &str,
    answer: &Result<T, Status>,
    before: Stage,
    after: Stage,
    failures: &mut Vec<String>,
) {
    let error = match answer {
        Ok(_) => None,
        Err(status) => match ProtocolError::from_status(status) {
            // The shard isn't there, as it was deleted; or no term of it leads yet, or any more
            Some(error @ ProtocolError::NodeIsNotLeader) => Some(error),
            // The shard is being deleted: it is closed, and its slot hasn't forgotten it
            Some(error @ ProtocolError::ResourceUnavailable) => Some(error),
            // Nothing else can come. An `Unavailable` of grpc-compio's has no details, and so comes here:
            // of a call that went from slot to slot, or whose slot is gone. So does one that hangs
            _ => {
                failures.push(format!(
                    "{call} from {before:?} to {after:?} got {status:?}"
                ));
                return;
            }
        },
    };
    if before != after {
        return;
    }
    let expected = match before {
        Stage::Led(_) => {
            WHILE_LED.fetch_add(1, Ordering::Relaxed);
            None
        }
        Stage::Deleted(_) => {
            WHILE_DELETED.fetch_add(1, Ordering::Relaxed);
            Some(ProtocolError::NodeIsNotLeader)
        }
        Stage::Moving => return,
    };
    if error != expected {
        failures.push(format!(
            "{call} of a shard that is {before:?} got {error:?}"
        ));
    }
}

/// Puts a value in `key`, on a connection of its own.
async fn put(cluster: &Cluster, shard: i64, key: &str) -> Result<(), Status> {
    let request = WriteRequest {
        shard: Some(shard),
        puts: vec![PutRequest {
            key: key.into(),
            value: b"v".to_vec(),
            ..PutRequest::default()
        }],
        ..WriteRequest::default()
    };
    let answer = call_public(cluster, "Write", &request).await?;
    let answer = WriteResponse::decode_from_slice(&answer).expect("the server's answer decodes");
    assert_eq!(answer.puts[0].status, KvStatus::OK);
    Ok(())
}

/// Whether `key` has a value, on a connection of its own.
async fn get(cluster: &Cluster, shard: i64, key: &str) -> Result<bool, Status> {
    let request = ReadRequest {
        shard: Some(shard),
        gets: vec![GetRequest {
            key: key.into(),
            ..GetRequest::default()
        }],
        ..ReadRequest::default()
    };
    let answer = call_public(cluster, "Read", &request).await?;
    let answer = ReadResponse::decode_from_slice(&answer).expect("the server's answer decodes");
    Ok(answer.gets[0].status == KvStatus::OK)
}

async fn call_public(
    cluster: &Cluster,
    method: &str,
    request: &impl Message,
) -> Result<Vec<u8>, Status> {
    let pool = ClientPool::new(None, None);
    let client = pool.client(&cluster.public_address(0))?;
    let method = format!("{PUBLIC}/{method}");
    let request = request.encode_to_bytes();
    let answer = client
        .invoke(&method, request, HeaderMap::new(), Some(LIMIT))
        .await;
    pool.close();
    answer.map(|answer| answer.to_vec())
}

/// Gives the server assignments that name it as the leader of `shard`, without which it takes no client.
async fn push_assignments(cluster: &Cluster, shard: i64) {
    let namespace = NamespaceShardsAssignment {
        assignments: vec![ShardAssignment {
            shard,
            leader: cluster.public_address(0).into_bytes(),
            ..ShardAssignment::default()
        }],
        ..NamespaceShardsAssignment::default()
    };
    let assignments = ShardAssignments {
        namespaces: [(NAMESPACE.to_owned(), namespace)].into_iter().collect(),
        allowed_authorities: vec![cluster.public_address(0).into_bytes()],
        ..ShardAssignments::default()
    };
    let pushed = call(cluster, "PushShardAssignments", &assignments).await;
    pushed.expect("the server takes the assignments");
    // Every slot follows them on its own
    oxia_rt::sleep(Duration::from_secs(1)).await;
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
        let raced = [Code::Aborted, Code::FailedPrecondition, Code::NotFound];
        // The one `Unavailable` that the server gives itself. grpc-compio's, which has no details, is of a
        // call that went from slot to slot, or whose slot is gone
        let is_closing =
            ProtocolError::from_status(error) == Some(ProtocolError::ResourceUnavailable);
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
        if raced.contains(&error.code()) || is_closing || closing {
            Race::Lost
        } else {
            Race::Unexpected
        }
    }
}
