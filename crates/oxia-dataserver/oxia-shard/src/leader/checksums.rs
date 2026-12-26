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

//! The records of the checksum of the database, as `checksum_scheduler.go`. Go runs one
//! scheduler over the leaders of the server; here each leader records its own.

use std::rc::Rc;
use std::time::{Duration, Instant};

use oxia_db::Database;
use oxia_proto::proto::{ControlRequest, RecordChecksumRequest};
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::leader::quorum::{Proposal, Quorum};

/// Records the checksum of the database every `interval`, if it has the feature, while `quorum`
/// leads.
pub(super) async fn run<F: Fs + 'static, R: 'static>(quorum: Rc<Quorum<F, R>>, interval: Duration) {
    let mut tick = Instant::now() + interval;
    loop {
        let sleep = oxia_rt::sleep_until(tick);
        if quorum.ctx().run_until_cancelled(sleep).await.is_none() {
            return;
        }
        let features = quorum.storage().db.features();
        if features.contains(Feature::FEATURE_DB_CHECKSUM) {
            record(&quorum).await;
        }
        // As Go's ticker, which drops the ticks that a slow receiver misses
        let now = Instant::now();
        tick += interval;
        if tick <= now {
            tick = now + interval;
        }
    }
}

/// Has each member record the checksum of its database at the same offset, that of an entry of
/// `quorum`, as Go's `ProposeRecordChecksum`. It logs whether the entry was applied.
async fn record<F: Fs + 'static, R: 'static>(quorum: &Quorum<F, R>) {
    let (shard, term) = (quorum.storage().env.shard, quorum.storage().term);
    let request = ControlRequest {
        value: RecordChecksumRequest::default().into(),
        ..ControlRequest::default()
    };
    let recorded = async { quorum.propose(Proposal::Control(request))?.await };
    match recorded.await {
        Ok(_) => tracing::debug!(shard, term, "Recorded checksum"),
        Err(error) => tracing::warn!(shard, term, %error, "Failed to record checksum"),
    }
}

#[cfg(test)]
#[path = "../test/leader/checksums.rs"]
mod tests;
