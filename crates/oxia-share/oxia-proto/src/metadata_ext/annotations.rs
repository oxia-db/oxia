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

//! The annotations of a configuration, whose keys `metadata.proto` documents.

use crate::io::oxia::proto::v1::ClusterConfiguration;

#[cfg(test)]
#[path = "../test/metadata_ext/annotations.rs"]
mod tests;

/// The data servers whose drain the user confirms.
const CONFIRMED_DRAINED_DATA_SERVERS: &str = "confirmed-drained-data-servers";

impl ClusterConfiguration {
    /// The names of the data servers whose drain the user confirms, as Go's
    /// `GetConfirmedDrainedDataServers`.
    pub fn confirmed_drained_data_servers(&self) -> impl Iterator<Item = &str> {
        let names = self.annotations.get(CONFIRMED_DRAINED_DATA_SERVERS);
        let names = names.into_iter().flat_map(|names| names.split(','));
        names.map(str::trim).filter(|name| !name.is_empty())
    }

    /// Takes a data server out of those whose drain is confirmed, and says whether it was one, as Go's
    /// `RemoveConfirmedDrainedDataServer`.
    pub fn remove_confirmed_drained_data_server(&mut self, name: &str) -> bool {
        let confirmed: Vec<_> = self.confirmed_drained_data_servers().collect();
        if !confirmed.contains(&name) {
            return false;
        }
        let kept: Vec<_> = confirmed
            .into_iter()
            .filter(|other| *other != name)
            .collect();
        let kept = kept.join(",");
        if kept.is_empty() {
            self.annotations.remove(CONFIRMED_DRAINED_DATA_SERVERS);
        } else {
            self.annotations
                .insert(CONFIRMED_DRAINED_DATA_SERVERS.to_owned(), kept);
        }
        true
    }

    /// The keys of the annotations that this version doesn't know, in their order, as Go's
    /// `ListUnknownAnnotations`.
    pub fn unknown_annotations(&self) -> impl Iterator<Item = &str> {
        let keys = self.annotations.keys().map(String::as_str);
        keys.filter(|key| *key != CONFIRMED_DRAINED_DATA_SERVERS)
    }
}
