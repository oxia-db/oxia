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

//! Scenarios of the sessions of the clients (docs/rust/5-testing.md §5.2), and of
//! their ephemeral records.

#![cfg(compio_sim)]

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::time::{Duration, Instant};

use compio_sim::rand;
use oxia_error::ProtocolError;
use oxia_integration::{
    Client, Cluster, Coordinator, add_followers, join, join_all, scenario, wait_caught_up,
};
use oxia_proto::io::oxia::proto::v1::{PutRequest, Status};

const CATCH_UP: Duration = Duration::from_secs(120);

/// The rounds of the scenario: the clients of each come at once, and the next term in
/// the middle of their calls, but for the last: its leader has to end what they started.
const ROUNDS: usize = 4;

const CLIENTS: usize = 12;

/// The shortest timeout of a session.
const TIMEOUT: Duration = Duration::from_secs(2);

const KEEP_ALIVE: Duration = Duration::from_millis(500);

/// The sessions that their clients keep alive, by their ids.
type Kept = RefCell<BTreeMap<i64, Session>>;

struct Session {
    /// When its client sent the last call that the leader answered: the session lives for
    /// [`TIMEOUT`] from then on, at least.
    alive_at: Instant,
    /// The key of its record, once the leader acknowledged it.
    key: Option<String>,
}

/// Clients create sessions, each with a record, and keep them alive, close them or
/// leave them. Some go away in the middle of a call, and the next term comes
/// meanwhile, most often as the leader crashes. In the end the shard has the sessions
/// that are kept alive, with their records, and nothing of the others: neither those
/// that were left, nor those whose client never heard that they exist.
#[test]
fn test_sessions_live_as_long_as_their_clients_through_leader_crashes() {
    scenario(
        "test_sessions_live_as_long_as_their_clients_through_leader_crashes",
        |_| async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            cluster.start_all().await.expect("the servers start");
            let (kept, is_done) = (Kept::default(), Cell::new(false));
            let rounds = async {
                let failures = rounds(&cluster, &coordinator, &client, &kept).await;
                is_done.set(true);
                failures
            };
            let keep_alive = keep_alive(&client, &coordinator, &kept, &is_done);
            let (failures, gone) = join(rounds, keep_alive).await;
            [failures, gone].concat()
        },
    );
}

async fn rounds(
    cluster: &Cluster,
    coordinator: &Coordinator<'_>,
    client: &Client<'_>,
    kept: &Kept,
) -> Vec<String> {
    let mut leader = elect(cluster, coordinator).await;
    for round in 1..=ROUNDS {
        let visits = (0..CLIENTS).map(|n| -> Pin<Box<dyn Future<Output = ()>>> {
            Box::pin(visit(client, leader, round * CLIENTS + n, kept))
        });
        let visits = join_all(visits.collect());
        if round == ROUNDS {
            visits.await;
            break;
        }
        let (_, next) = join(visits, next_term(cluster, coordinator, leader)).await;
        leader = next;
        if let Err(behind) = wait_caught_up(cluster, coordinator, CATCH_UP).await {
            return behind;
        }
        oxia_rt::sleep(random(TIMEOUT)).await;
    }
    oxia_rt::sleep(2 * TIMEOUT).await;
    check(client, leader, kept).await
}

/// The next term comes in the middle of the calls to `leader`, most often as it crashes.
/// Returns the next leader.
async fn next_term(cluster: &Cluster, coordinator: &Coordinator<'_>, leader: usize) -> usize {
    oxia_rt::sleep(random(Duration::from_millis(20))).await;
    if rand::u64() % 3 > 0 {
        cluster.crash(leader);
        let started = cluster.start(leader).await;
        started.expect("a crashed server starts");
    }
    elect(cluster, coordinator).await
}

/// Elects a leader that every other server follows. A leader that crashed with entries
/// that no one else has is refused by the next one, whose last entry is of an earlier
/// term: the election after that one takes it.
async fn elect(cluster: &Cluster, coordinator: &Coordinator<'_>) -> usize {
    loop {
        let leader = coordinator.elect_with_retries().await;
        if add_followers(cluster, coordinator, CATCH_UP).await.is_ok() {
            return leader;
        }
    }
}

/// The client `n` creates a session with a record, through `leader`. It then keeps it
/// alive, closes it or leaves it.
async fn visit(client: &Client<'_>, leader: usize, n: usize, kept: &Kept) {
    let (alive_at, stays) = (Instant::now(), n % 3 == 0);
    let created = impatient(client.create_session(leader, TIMEOUT)).await;
    let Some(Ok(session)) = created else {
        return;
    };
    if stays {
        let is_kept = Session {
            alive_at,
            key: None,
        };
        kept.borrow_mut().insert(session, is_kept);
    }
    let key = format!("record-{n}");
    let ephemeral = PutRequest {
        key: key.clone().into(),
        value: b"v".to_vec(),
        session_id: Some(session),
        ..PutRequest::default()
    };
    let written = client.write_record(leader, ephemeral).await;
    if stays && written.is_ok_and(|put| put.status == Status::OK) {
        if let Some(session) = kept.borrow_mut().get_mut(&session) {
            session.key = Some(key);
        }
    } else if n % 3 == 1 {
        impatient(client.close_session(leader, session)).await;
    }
}

/// Keeps the sessions of `kept` alive until `is_done`, through the leader of the moment.
/// Returns those that a leader doesn't have, though they were alive.
async fn keep_alive(
    client: &Client<'_>,
    coordinator: &Coordinator<'_>,
    kept: &Kept,
    is_done: &Cell<bool>,
) -> Vec<String> {
    let mut gone = Vec::new();
    while !is_done.get() {
        oxia_rt::sleep(KEEP_ALIVE).await;
        let Some(leader) = coordinator.leader() else {
            continue;
        };
        let sent_at = Instant::now();
        let ids: Vec<_> = kept.borrow().keys().copied().collect();
        let calls = ids.iter().map(|id| -> Pin<Box<dyn Future<Output = _>>> {
            let kept = client.keep_alive(leader, *id);
            Box::pin(oxia_rt::timeout(KEEP_ALIVE, kept))
        });
        let answers = join_all(calls.collect()).await;
        let mut kept = kept.borrow_mut();
        for (id, answer) in ids.iter().zip(answers) {
            match answer {
                Ok(Ok(())) => {
                    if let Some(session) = kept.get_mut(id) {
                        session.alive_at = sent_at;
                    }
                }
                Ok(Err(status)) if is_not_found(&status) => {
                    let session = kept.remove(id);
                    if let Some(alive_for) = session.map(|session| session.alive_at.elapsed())
                        && alive_for < TIMEOUT
                    {
                        gone.push(format!(
                            "the session {id} is gone, {alive_for:?} after a call"
                        ));
                    }
                }
                // The leader of the moment doesn't answer
                _ => {}
            }
        }
    }
    gone
}

fn is_not_found(status: &oxia_error::Status) -> bool {
    ProtocolError::from_status(status) == Some(ProtocolError::SessionNotFound)
}

/// Checks that `leader` has the sessions of `kept`, with their records, and nothing of
/// another one.
async fn check(client: &Client<'_>, leader: usize, kept: &Kept) -> Vec<String> {
    let has = join(client.sessions(leader), client.scan(leader)).await;
    let (Ok(sessions), Ok(records)) = &has else {
        return vec![format!("leader {leader} answers {has:?}")];
    };
    let kept = kept.borrow();
    let mut failures = Vec::new();
    if !sessions.iter().eq(kept.keys()) {
        let kept = kept.keys();
        failures.push(format!("the sessions are {sessions:?}, not {kept:?}"));
    }
    let mut keys = Vec::new();
    for record in records {
        let key = record.key.as_deref().unwrap_or_default();
        let session = record.version.as_option().and_then(|v| v.session_id);
        if !session.is_some_and(|session| kept.contains_key(&session)) {
            let key = key.escape_ascii();
            failures.push(format!("{key} is left of the session {session:?}"));
        }
        keys.push(key);
    }
    for (id, session) in kept.iter() {
        if let Some(key) = &session.key
            && !keys.contains(&key.as_bytes())
        {
            failures.push(format!("{key}, of the session {id}, is gone"));
        }
    }
    failures
}

/// What `call` returns, or none: one client in three goes away in the middle.
async fn impatient<T>(call: impl Future<Output = T>) -> Option<T> {
    if rand::u64() % 3 > 0 {
        return Some(call.await);
    }
    let patience = random(Duration::from_millis(4));
    oxia_rt::timeout(patience, call).await.ok()
}

/// A random time below `limit`.
fn random(limit: Duration) -> Duration {
    limit.mul_f64((rand::u64() % 1_000) as f64 / 1_000.0)
}
