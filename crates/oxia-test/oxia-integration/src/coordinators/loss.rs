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

//! How a coordinator that is held at a step loses the leadership.

use std::time::Duration;

use compio_sim::rand::below;

use super::{Coordinators, Hold};

#[cfg(test)]
#[path = "../test/coordinators/loss.rs"]
mod tests;

/// What happens to a coordinator that leads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Loss {
    /// It dies, and is started again: whoever leads next goes on from what is stored.
    Killed,
    /// It is [paused](Coordinators::pause) until another one leads.
    Paused,
    /// It [goes on](Coordinators::mislead) beside the next one for a while, as if it still led.
    Misled,
}

/// How long another coordinator leads at most before the one that lost the leadership goes on, and then before that one
/// hears of it.
const OVERTAKEN: Duration = Duration::from_secs(10);

impl Coordinators<'_> {
    /// Takes the leadership from the coordinator `leader`, which `hold` holds at a step, by `loss`. It goes on with
    /// that step, unless it dies, once another one leads.
    ///
    /// # Errors
    ///
    /// No other one leads within `limit`.
    pub async fn lose(
        &self,
        leader: usize,
        hold: Hold,
        loss: Loss,
        limit: Duration,
    ) -> Result<(), String> {
        let lease = self.leases();
        match loss {
            Loss::Killed => {
                self.kill(leader);
                drop(hold);
                self.start(leader).await;
                return Ok(());
            }
            Loss::Paused => self.pause(leader),
            Loss::Misled => self.mislead(leader),
        }
        let overtaken = self.wait_leader(lease, limit).await;
        sleep_up_to(OVERTAKEN).await;
        drop(hold);
        sleep_up_to(OVERTAKEN).await;
        self.reconnect(leader);
        overtaken.map(drop)
    }
}

async fn sleep_up_to(limit: Duration) {
    oxia_rt::sleep(Duration::from_millis(below(limit.as_millis() as u64))).await;
}
