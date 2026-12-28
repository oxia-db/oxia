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

use std::rc::Rc;
use std::time::Duration;

use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::{
    DataServerIdentity, EnsembleChangeMetadata, ShardMetadata, ShardStatus,
};
use oxia_proto::replication::Feature;
use tracing::Level;
use tracing::subscriber::DefaultGuard;

use crate::feature::Features;
use crate::rpc::tests::{FakeDataServer, FakeDataServers, new_term_response};
use crate::shard::ShardController;
use crate::shard::metrics::ShardMetrics;
use crate::shard::shard_controller::ShardPeriods;

pub(crate) const NAMESPACE: &str = "default";

/// The shard of the tests.
pub(crate) const SHARD: i64 = 5;

pub(crate) type TestController = ShardController<FakeDataServers>;

/// The data servers that a test scripts, `s1` to `s6`.
pub(crate) struct Cluster {
    pub(crate) servers: Rc<FakeDataServers>,
    pub(crate) periods: ShardPeriods,
    /// The output of a test that fails has the logs.
    _logs: DefaultGuard,
}

impl Cluster {
    pub(crate) fn new() -> Self {
        let logs = tracing_subscriber::fmt()
            .with_max_level(Level::DEBUG)
            .with_test_writer()
            .finish();
        Cluster {
            servers: Rc::default(),
            periods: ShardPeriods {
                fence_grace: Duration::from_millis(20),
            },
            _logs: tracing::subscriber::set_default(logs),
        }
    }

    /// The controller of [`SHARD`].
    pub(crate) fn controller(&self) -> TestController {
        ShardController {
            shard: SHARD,
            periods: self.periods,
            provider: Rc::clone(&self.servers),
            metrics: ShardMetrics::new(NAMESPACE, SHARD),
        }
    }

    pub(crate) fn get(&self, name: &str) -> Rc<FakeDataServer> {
        self.servers.get(&server(name))
    }

    /// `name` answers `NewTerm` with the head entry `offset` of `term`.
    pub(crate) fn fences(&self, name: &str, term: i64, offset: i64) {
        self.get(name)
            .new_term
            .answer(Ok(new_term_response(term, offset)));
    }

    /// `name` answers `NewTerm` as [`fences`](Self::fences), with features that it has enabled.
    pub(crate) fn fences_with(&self, name: &str, term: i64, offset: i64, enabled: &[Feature]) {
        let mut response = new_term_response(term, offset);
        response.features_enabled = features(enabled);
        self.get(name).new_term.answer(Ok(response));
    }

    /// `name` fails the next `NewTerm`.
    pub(crate) fn misses_fence(&self, name: &str) {
        self.get(name).new_term.answer(Err(unreachable()));
    }

    /// Waits until each of `names` is asked for the term.
    pub(crate) async fn expect_fence(&self, names: &[&str], term: i64) {
        for name in names {
            self.get(name).new_term.expect(SHARD, term).await;
        }
    }
}

pub(crate) fn unreachable() -> Status {
    Status::unavailable("unreachable")
}

pub(crate) fn features(features: &[Feature]) -> Features {
    features.iter().copied().map(Into::into).collect()
}

pub(crate) fn server(name: &str) -> DataServerIdentity {
    DataServerIdentity {
        name: Some(name.to_owned()),
        public: format!("{name}:9091"),
        internal: format!("{name}:8191"),
        ..Default::default()
    }
}

pub(crate) fn servers(names: &[&str]) -> Vec<DataServerIdentity> {
    names.iter().map(|name| server(name)).collect()
}

/// A shard in the term 1 that never had a leader.
pub(crate) fn new_shard(ensemble: &[&str]) -> ShardMetadata {
    ShardMetadata {
        term: 1,
        ensemble: servers(ensemble),
        ..Default::default()
    }
}

/// A shard that the first of `ensemble` leads in `term`, with which every member has caught up.
pub(crate) fn steady_shard(term: i64, ensemble: &[&str]) -> ShardMetadata {
    ShardMetadata {
        status: ShardStatus::SteadyState.into(),
        term,
        leader: server(ensemble[0]).into(),
        ensemble: servers(ensemble),
        ensemble_caught_up: true,
        ..Default::default()
    }
}

pub(crate) fn change(from: &str, to: &str) -> EnsembleChangeMetadata {
    EnsembleChangeMetadata {
        from: server(from).into(),
        to: server(to).into(),
        ..Default::default()
    }
}

/// The names of `servers`.
pub(crate) fn names(servers: &[DataServerIdentity]) -> Vec<&str> {
    servers
        .iter()
        .map(DataServerIdentity::name_or_default)
        .collect()
}
