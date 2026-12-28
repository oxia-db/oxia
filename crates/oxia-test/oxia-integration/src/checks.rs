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

use std::time::Duration;

use oxia_error::{Code, ProtocolError};
use oxia_proto::io::oxia::proto::v1::GetResponse;

use crate::{Client, Cluster, Coordinator, History};

#[cfg(test)]
#[path = "test/checks.rs"]
mod tests;

/// How often [`wait_caught_up`] asks a follower how far it is.
const CATCH_UP_POLL: Duration = Duration::from_millis(100);

/// How long a client may take to connect again to a server that started again.
const RECONNECTS: Duration = Duration::from_secs(5);

/// How often [`wait_until`] looks again.
const WAIT_POLL: Duration = Duration::from_millis(10);

/// Waits, up to `limit`, until `done`: a step of a scenario that follows from
/// what the cluster does.
///
/// # Errors
///
/// `what` it waited for, which didn't come.
pub async fn wait_until(
    limit: Duration,
    what: &str,
    done: impl AsyncFn() -> bool,
) -> Result<(), String> {
    let waited = async {
        while !done().await {
            oxia_rt::sleep(WAIT_POLL).await;
        }
    };
    let waited = oxia_rt::timeout(limit, waited).await;
    waited.map_err(|_| format!("{what}: not within {limit:?}"))
}

/// Waits, up to `catch_up`, for every follower that runs to reach the head
/// entry of the coordinator's leader, through calls that the gRPC faults
/// leave alone: the convergence of the cluster once a scenario's faults are
/// healed.
///
/// # Errors
///
/// Each follower that didn't catch up, or that the check couldn't ask, and a
/// leader that doesn't lead or doesn't answer.
pub async fn wait_caught_up(
    cluster: &Cluster,
    coordinator: &Coordinator<'_>,
    catch_up: Duration,
) -> Result<(), Vec<String>> {
    let Some(leader) = coordinator.leader() else {
        return Err(vec!["no leader is elected".to_owned()]);
    };
    let head = match coordinator.check_status(leader).await {
        Ok(status) if coordinator.leads(&status) => status.head_offset,
        Ok(_) => {
            let term = coordinator.term();
            return Err(vec![format!("leader {leader} doesn't lead term {term}")]);
        }
        Err(status) => return Err(vec![format!("leader {leader} answers {status}")]),
    };
    let mut failures = Vec::new();
    for i in (0..cluster.len()).filter(|i| *i != leader && cluster.is_running(*i)) {
        let caught_up = async {
            loop {
                match coordinator.check_status(i).await {
                    Ok(status) if status.head_offset >= head => return Ok(status.head_offset),
                    Ok(_) => oxia_rt::sleep(CATCH_UP_POLL).await,
                    Err(status) => return Err(status),
                }
            }
        };
        match oxia_rt::timeout(catch_up, caught_up).await {
            Ok(Ok(offset)) if offset == head => {}
            Ok(Ok(offset)) => failures.push(format!(
                "follower {i} is at {offset}, past the leader's head {head}"
            )),
            Ok(Err(status)) => failures.push(format!("follower {i} answers {status}")),
            Err(_) => failures.push(format!(
                "follower {i} is behind the leader's head {head} after {catch_up:?}"
            )),
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures)
    }
}

/// Has every other server follow the leader of `coordinator`, each within
/// `limit`.
///
/// # Errors
///
/// Each server that doesn't, and why, if its leader refuses it.
pub async fn add_followers(
    cluster: &Cluster,
    coordinator: &Coordinator<'_>,
    limit: Duration,
) -> Result<(), Vec<String>> {
    let mut failures = Vec::new();
    for i in (0..cluster.len()).filter(|i| Some(*i) != coordinator.leader()) {
        let added = coordinator.add_follower_with_retries(i);
        match oxia_rt::timeout(limit, added).await {
            Ok(Ok(())) => {}
            Ok(Err(status)) => failures.push(format!("server {i} doesn't follow: {status}")),
            Err(_) => failures.push(format!("server {i} doesn't follow after {limit:?}")),
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures)
    }
}

/// Reads every key that the puts of `history` wrote, on server `leader`,
/// through calls that the gRPC faults leave alone, and checks each read
/// against what the puts allow ([`History::check`]): the final reads of a
/// scenario, once its faults are healed and its followers caught up.
///
/// It first waits for the connection of the client, which may still be in its
/// backoff if the server started again just before.
///
/// Returns each failure: a read that failed (the cluster's, since nothing
/// injects faults into these calls), a read the history doesn't allow, and
/// a history with no acknowledged put, which checked nothing.
pub async fn check_history(client: &Client<'_>, history: &History, leader: usize) -> Vec<String> {
    let mut failures = Vec::new();
    if let Some(key) = history.keys().next() {
        let connected = async || match client.check_get(leader, key).await {
            // Not an answer of the server, which has its reason
            Err(status) if status.code() == Code::Unavailable => {
                ProtocolError::from_status(&status).is_some()
            }
            _ => true,
        };
        // If it never comes, the reads say so
        let _ = wait_until(RECONNECTS, "the connection of the client", connected).await;
    }
    for key in history.keys() {
        match client.check_get(leader, key).await {
            Ok(read) => failures.extend(
                history
                    .check(key, read.as_ref())
                    .err()
                    .map(|failure| format!("{failure}, in {history:?}")),
            ),
            Err(status) => failures.push(format!("the final read of {key:?} fails with {status}")),
        }
    }
    if history.counts().0 == 0 {
        failures.push(format!("no put was acknowledged: {history:?}"));
    }
    failures
}

/// Makes each server the leader in turn, and compares what `client` scans on
/// it: the members of a shard hold the same records, whichever leads. Each has
/// up to `catch_up` to follow, and again to get the entries that it lacks, while
/// nothing writes any more. The log of each must have an entry: a member that a
/// snapshot leaves without one doesn't get to lead before the others.
///
/// Returns each failure: a member that didn't follow or catch up, that couldn't
/// lead or be read, and one whose records aren't those of the first.
pub async fn check_members(
    cluster: &Cluster,
    coordinator: &Coordinator<'_>,
    client: &Client<'_>,
    catch_up: Duration,
) -> Vec<String> {
    let mut failures = Vec::new();
    let mut first: Option<(usize, Vec<GetResponse>)> = None;
    for i in 0..cluster.len() {
        if let Err(behind) = wait_caught_up(cluster, coordinator, catch_up).await {
            failures.extend(behind);
        }
        match coordinator.transfer(i).await {
            Ok(leader) if leader == i => {}
            elected => {
                failures.push(format!("server {i} doesn't get to lead: {elected:?}"));
                continue;
            }
        }
        if let Err(others) = add_followers(cluster, coordinator, catch_up).await {
            failures.extend(others);
        }
        let records = match client.scan(i).await {
            Ok(records) => records,
            Err(status) => {
                failures.push(format!("the scan of server {i} fails with {status}"));
                continue;
            }
        };
        match &first {
            None => first = Some((i, records)),
            Some((_, expected)) if *expected == records => {}
            Some((other, expected)) => failures.push(format!(
                "server {i} holds {}, and server {other} {}",
                describe(&records),
                describe(expected),
            )),
        }
    }
    failures
}

/// The records of a scan: how many, and the key and the version of each.
fn describe(records: &[GetResponse]) -> String {
    let records: Vec<_> = records
        .iter()
        .map(|record| {
            let key = record.key.as_deref().unwrap_or_default().escape_ascii();
            format!("{key}@{}", record.version.version_id)
        })
        .collect();
    format!("{} records, {}", records.len(), records.join(" "))
}
