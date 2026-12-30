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

//! What keeps the entries of a log for its retention, as Go's `trimmer.go`: a member that was away goes on
//! from them, where it would need a snapshot of the whole database.

use std::time::Duration;

use oxia_async::CancellationToken;

use crate::error::ShardError;
use crate::log::{WatchedOffset, read_entry, to_offset};

const MIN_TRIMMING_INTERVAL: Duration = Duration::from_millis(500);

/// Go's `DefaultCheckInterval`.
const MAX_TRIMMING_INTERVAL: Duration = Duration::from_secs(10 * 60);

/// Tells a log how far it may trim, for as long as it is open. fanwal does the rest by itself: it removes
/// each segment whose entries are all up to there, once it had the database flushed.
pub(crate) struct LogTrimmer {
    pub(crate) namespace: String,
    pub(crate) shard: i64,
    pub(crate) wal: fanwal::Log,
    /// What the database applied. The entries up to it are committed: nothing else drops them.
    pub(crate) applied: WatchedOffset,
    /// The last entry that the log may drop, which the trimmer alone moves.
    pub(crate) expired: WatchedOffset,
    pub(crate) retention: Duration,
}

impl LogTrimmer {
    /// Makes a pass every [`trimming_interval`], until `ctx` is cancelled. That can cut one that waits for the disk:
    /// a pass changes nothing before its end.
    pub(crate) async fn run(self, ctx: CancellationToken) {
        let pass = async || {
            oxia_rt::sleep(trimming_interval(self.retention)).await;
            if let Err(error) = self.trim(oxia_rt::now_millis()).await {
                tracing::error!(
                    namespace = self.namespace,
                    shard = self.shard,
                    %error,
                    "Failed to trim the wal"
                );
            }
        };
        while ctx.run_until_cancelled(pass()).await.is_some() {}
    }

    /// Lets the log drop its entries up to the last one that is past the retention at `now`, in milliseconds
    /// since the epoch, of those that the database applied. A binary search finds it, as Go's: the times that the
    /// leaders gave the entries grow with their offsets, as far as their clocks agree.
    ///
    /// # Errors
    ///
    /// Those of [`read_entry`]. The log drops nothing more then.
    async fn trim(&self, now: u64) -> Result<(), ShardError> {
        let retention = u64::try_from(self.retention.as_millis()).unwrap_or(u64::MAX);
        let cutoff = now.saturating_sub(retention);
        // The first entry that stays is in [low, high], after those that the log may drop already: fanwal can
        // remove them while this reads
        let mut low = to_offset(self.wal.first_offset()).max(self.expired.get() + 1);
        let mut high = self.applied.get() + 1;
        while low < high {
            let middle = low + (high - low) / 2;
            if read_entry(&self.wal, middle, |entry| entry.timestamp).await? <= cutoff {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        self.expired.set(low - 1);
        Ok(())
    }
}

/// The time between two passes over a log that keeps its entries for `retention`. Go's is always 10 minutes, by
/// which a log would keep them much longer than a short retention asks.
fn trimming_interval(retention: Duration) -> Duration {
    retention.clamp(MIN_TRIMMING_INTERVAL, MAX_TRIMMING_INTERVAL)
}

#[cfg(test)]
#[path = "test/log_trimmer.rs"]
mod tests;
