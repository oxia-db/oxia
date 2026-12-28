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

//! The election of the coordinator that leads, by the Lease, as client-go's `LeaderElector`.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime};

use oxia_async::CancellationToken;
use oxia_rt::{sleep, sleep_until, timeout};
use tokio::select;
use tracing::{info, warn};

use super::client::Client;
use super::lease::{Lease, LeaseRecord};
use crate::error::MetadataError;

#[cfg(test)]
#[path = "../test/kubernetes/election.rs"]
mod tests;

/// The times of an election. All the coordinators have to have the same.
#[derive(Debug, Clone, Copy)]
pub(super) struct ElectionTimes {
    /// How long the Lease is a coordinator's after each renewal, in seconds.
    pub lease_seconds: i32,
    /// How long its holder tries to renew it before it gives up. It is less than the Lease lasts, so that
    /// the holder stops before another starts.
    pub renew_deadline: Duration,
    /// How long it waits between two tries.
    pub retry_period: Duration,
}

/// Go's, which are those that client-go advises.
pub(super) const ELECTION_TIMES: ElectionTimes = ElectionTimes {
    lease_seconds: 15,
    renew_deadline: Duration::from_secs(10),
    retry_period: Duration::from_secs(2),
};

/// client-go's `JitterFactor`.
const JITTER_FACTOR: f64 = 1.2;

/// The part of one coordinator in the election.
#[derive(Debug)]
pub(super) struct Election {
    client: Rc<Client>,
    lease_name: String,
    /// The name of this coordinator.
    name: String,
    times: ElectionTimes,
    /// The Lease as this process saw it last, or `None` if there was none.
    seen: RefCell<Option<SeenLease>>,
}

/// A Lease that this process saw.
#[derive(Debug, Clone)]
struct SeenLease {
    lease: Lease,
    /// When it saw the record change.
    changed_at: Instant,
}

impl Election {
    /// The part of the coordinator `name` in the election by the Lease `lease_name`.
    pub fn new(client: Rc<Client>, lease_name: &str, name: &str, times: ElectionTimes) -> Self {
        Self {
            client,
            lease_name: lease_name.to_owned(),
            name: name.to_owned(),
            times,
            seen: RefCell::new(None),
        }
    }

    /// The name of the coordinator that had the Lease as this process saw it last.
    pub fn holder(&self) -> Option<String> {
        let seen = self.seen.borrow();
        let holder = &seen.as_ref()?.lease.record.holder_identity;
        (!holder.is_empty()).then(|| holder.clone())
    }

    /// Takes the Lease, once nobody holds it, unless `ctx` ends before.
    ///
    /// # Errors
    ///
    /// `ctx` ended.
    pub async fn acquire_lease(&self, ctx: &CancellationToken) -> Result<(), MetadataError> {
        loop {
            match self.try_acquire().await {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(error) => warn!(%error, "Can't take the lease, trying again"),
            }
            select! {
                biased;
                () = ctx.cancelled() => return Err(MetadataError::Closed),
                () = sleep(jittered(self.times.retry_period, random_ratio())) => {}
            }
        }
    }

    /// The worker that renews the Lease, which this coordinator holds. It ends once another one holds it,
    /// or once it couldn't renew it in time, and so has to stop before another takes it. Once `ctx` ends, it
    /// gives the Lease up.
    pub async fn renew_lease(&self, ctx: &CancellationToken) {
        let ElectionTimes {
            renew_deadline,
            retry_period,
            ..
        } = self.times;
        let mut give_up_at = Instant::now() + retry_period + renew_deadline;
        loop {
            select! {
                biased;
                () = ctx.cancelled() => return self.release().await,
                () = sleep_until(give_up_at.min(Instant::now() + retry_period)) => {}
            }
            let left = give_up_at.saturating_duration_since(Instant::now());
            match timeout(left, self.try_renew()).await {
                Ok(Ok(true)) => give_up_at = Instant::now() + retry_period + renew_deadline,
                Ok(Ok(false)) => {
                    warn!(holder = self.holder(), "The lease was lost to another");
                    return;
                }
                Ok(Err(error)) => warn!(%error, "Can't renew the lease, trying again"),
                Err(_) => {
                    warn!("The lease was lost: it couldn't be renewed in time");
                    return;
                }
            }
        }
    }

    /// Gives up the Lease, if this coordinator holds it, so that another takes it at once.
    pub async fn release(&self) {
        if let Err(error) = self.try_release().await {
            warn!(%error, "Can't give the lease up: another takes it once it expires");
        }
    }

    /// Takes the Lease, and returns whether it did.
    async fn try_acquire(&self) -> Result<bool, MetadataError> {
        self.look().await?;
        self.claim().await
    }

    /// Renews the Lease, and returns whether this coordinator still holds it.
    async fn try_renew(&self) -> Result<bool, MetadataError> {
        // Nobody else changes the Lease of a holder: it is most likely as this process saw it last
        if matches!(self.claim().await, Ok(true)) {
            return Ok(true);
        }
        self.look().await?;
        // Someone may have deleted it, but if nobody holds it, another may have led since: client-go takes it
        // then, and goes on
        let is_ours = |seen: &SeenLease| seen.lease.record.holder_identity == self.name;
        if !self.seen.borrow().as_ref().is_none_or(is_ours) {
            return Ok(false);
        }
        self.claim().await
    }

    async fn try_release(&self) -> Result<(), MetadataError> {
        self.look().await?;
        let seen = self.seen.borrow().clone();
        if let Some(SeenLease { mut lease, .. }) = seen
            && lease.record.holder_identity == self.name
        {
            lease.record = lease.record.released(SystemTime::now());
            self.see(self.client.update_lease(&self.lease_name, &lease).await?);
        }
        Ok(())
    }

    /// Reads the Lease.
    async fn look(&self) -> Result<(), MetadataError> {
        match self.client.lease(&self.lease_name).await? {
            Some(lease) => self.see(lease),
            None => *self.seen.borrow_mut() = None,
        }
        Ok(())
    }

    /// Stores the record with which this coordinator holds the Lease, unless another held it as this process
    /// saw it last, and returns whether it did.
    async fn claim(&self) -> Result<bool, MetadataError> {
        let record = LeaseRecord::new(&self.name, self.times.lease_seconds, SystemTime::now());
        let seen = self.seen.borrow().clone();
        let stored = match seen {
            None => {
                let lease = Lease::new(&self.lease_name, record);
                self.client.create_lease(&lease).await?
            }
            Some(SeenLease {
                mut lease,
                changed_at,
            }) => {
                let succeeded = lease
                    .record
                    .succeeded_by(record, changed_at, Instant::now());
                let Some(record) = succeeded else {
                    return Ok(false);
                };
                lease.record = record;
                self.client.update_lease(&self.lease_name, &lease).await?
            }
        };
        self.see(stored);
        Ok(true)
    }

    /// Keeps `lease` as the one that this process saw last.
    fn see(&self, lease: Lease) {
        let mut seen = self.seen.borrow_mut();
        let last = seen
            .as_ref()
            .map(|seen| (&seen.lease.record, seen.changed_at));
        let changed_at = match last {
            Some((record, changed_at)) if *record == lease.record => changed_at,
            _ => Instant::now(),
        };
        let holder = &lease.record.holder_identity;
        if last.is_none_or(|(record, _)| record.holder_identity != *holder) {
            info!(holder, "The lease has another holder");
        }
        *seen = Some(SeenLease { lease, changed_at });
    }
}

/// `period`, and up to 1.2 times as much more, by `ratio` from 0 to 1, as client-go's `wait.Jitter`: the
/// coordinators that wait for the Lease don't all try at once.
fn jittered(period: Duration, ratio: f64) -> Duration {
    period + period.mul_f64(JITTER_FACTOR * ratio)
}

/// A random number from 0 to 1.
fn random_ratio() -> f64 {
    // Without one, the waits lose their jitter only
    f64::from(getrandom::u32().unwrap_or_default()) / f64::from(u32::MAX)
}
