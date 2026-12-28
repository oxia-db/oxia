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

use oxia_proto::io::oxia::proto::v1::{
    DataServerIdentity, EnsembleChangeMetadata, ShardMetadata, ShardStatus,
};
use oxia_proto::replication::Feature;

use crate::feature::Features;

/// The shard of the tests.
pub(crate) const SHARD: i64 = 5;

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
