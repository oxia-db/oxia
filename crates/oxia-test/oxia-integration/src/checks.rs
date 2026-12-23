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

use crate::{Client, Cluster, Coordinator, History};

#[cfg(test)]
#[path = "test/checks.rs"]
mod tests;

/// How often [`wait_caught_up`] asks a follower how far it is.
const CATCH_UP_POLL: Duration = Duration::from_millis(100);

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
                    Ok(_) => cluster.runtime().sleep(CATCH_UP_POLL).await,
                    Err(status) => return Err(status),
                }
            }
        };
        match cluster.runtime().timeout(catch_up, caught_up).await {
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

/// Reads every key that the puts of `history` wrote, on server `leader`,
/// through calls that the gRPC faults leave alone, and checks each read
/// against what the puts allow ([`History::check`]): the final reads of a
/// scenario, once its faults are healed and its followers caught up.
///
/// Returns each failure: a read that failed (the cluster's, since nothing
/// injects faults into these calls), a read the history doesn't allow, and
/// a history with no acknowledged put, which checked nothing.
pub async fn check_history(client: &Client<'_>, history: &History, leader: usize) -> Vec<String> {
    let mut failures = Vec::new();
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
