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

//! The anti-affinities of a namespace: with one on the label `zone`, no two members of a shard share a
//! zone, so that losing a zone loses at most one replica.

use oxia_proto::io::oxia::proto::v1::AntiAffinity;

use crate::ClusterStats;

#[cfg(test)]
#[path = "test/anti_affinity.rs"]
mod tests;

/// Whether a data server can't be in the ensemble of `members`, all by their index in `stats`: it lacks
/// a label of `anti_affinities`, or shares its value with a member. As Go's `Conflicts`.
///
/// The relaxed anti-affinities are kept as strictly as the strict ones.
pub(crate) fn conflicts(
    stats: &ClusterStats,
    anti_affinities: &[AntiAffinity],
    members: impl Iterator<Item = usize> + Clone,
    data_server: usize,
) -> bool {
    let value_of = |server: usize, label| stats.data_servers[server].labels.get(label);
    let mut labels = anti_affinities.iter().flat_map(|of| &of.labels);
    labels.any(|label| {
        let value = value_of(data_server, label);
        value.is_none()
            || members
                .clone()
                .any(|member| value_of(member, label) == value)
    })
}
