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

//! The standalone server, as Go's `dataserver.Standalone`: a data server
//! that serves the clients without a coordinator, for development and tests
//! ([compatibility](../../../../../docs/rust/4-compatibility.md) §4).
//!
//! It leads every shard of the namespace `default` itself, with a
//! replication factor of one, and tells the clients that the authority they
//! connected to leads them all. It serves the public port, with the health
//! service of gRPC, and the metrics, but no internal port, and keeps no
//! `MANIFEST`. Its shards lead before the public port serves: once a client
//! connects, the server is ready, which its health service says too.

use std::future::pending;
use std::rc::Rc;

use buffa::{Message, MessageView};
use oxia_config::DEFAULT_NAMESPACE;
use oxia_proto::replication::{
    BecomeLeaderRequest, BecomeLeaderRequestView, Feature, KeySortingType, NewTermOptions,
    NewTermOptionsView, NewTermRequest, NewTermRequestView,
};

use crate::option::Options;
use crate::server::{Server, StandaloneShard, StandaloneShards, StartError, ThreadError};
use oxia_dsdp::controller::shards_director::DirectorError;

#[cfg(test)]
#[path = "test/standalone.rs"]
mod tests;

/// The features that a standalone server enables on its shards, as Go's: those
/// that are safe on one node, without those of a cluster, such as the
/// checksums of the databases.
const FEATURES: [Feature; 10] = [
    Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION,
    Feature::FEATURE_ORDERED_WRITES,
    Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP,
    Feature::FEATURE_SEQUENCE_LAST_KEY_SEPARATOR,
    Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING,
    Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS,
    Feature::FEATURE_SEQUENCE_KEY_VALIDATION,
    Feature::FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED,
    Feature::FEATURE_RANGE_END_INCLUSIVE,
    Feature::FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION,
];

/// The configuration of a standalone server, as Go's `StandaloneConfig`.
#[derive(Debug, Clone)]
pub struct StandaloneConfig {
    /// The options of the data server. The standalone server takes those of
    /// its public port, of its storage, of its metrics and of its logs, and
    /// ignores those of the internal port, of the replication and of the
    /// scheduler.
    pub data_server_options: Options,
    /// How many shards the namespace `default` has: 0 is taken as 1, as Go
    /// does.
    pub num_shards: u32,
    /// Whether the shards keep the notifications of their changes for the
    /// clients.
    pub notifications_enabled: bool,
    /// How the keys of the shards sort. The shards created before keep their
    /// own.
    pub key_sorting: KeySortingType,
}

impl Default for StandaloneConfig {
    /// The configuration that `oxia standalone` takes without flags: one shard,
    /// with the notifications, and the keys in hierarchical order.
    fn default() -> Self {
        StandaloneConfig {
            data_server_options: Options::default(),
            num_shards: 1,
            notifications_enabled: true,
            key_sorting: KeySortingType::HIERARCHICAL,
        }
    }
}

/// A standalone server, which serves until it is closed.
///
/// Dropped, it closes on its threads, which nothing waits for.
#[derive(Debug)]
pub struct Standalone {
    server: Server,
}

impl Standalone {
    /// Starts a standalone server with `config`, as Go's `NewStandalone`, and
    /// returns once each of its shards leads, in a new term, and its public
    /// port serves.
    ///
    /// # Errors
    ///
    /// Those of [`Server::try_new`]; and [`StartError::Lead`] when a shard can't
    /// be opened or refuses to lead, such as one whose log is corrupted, one
    /// that has enabled a feature that this binary doesn't support, or one
    /// at the last term. What the server started has then ended, and its
    /// ports are free.
    pub fn try_new(config: StandaloneConfig) -> Result<Standalone, StartError> {
        let shards = StandaloneShards {
            count: config.num_shards.max(1),
            key_sorting: config.key_sorting,
        };
        tracing::info!(?config, "Starting Oxia standalone");
        let term_options = NewTermOptions {
            enable_notifications: config.notifications_enabled,
            key_sorting: config.key_sorting.into(),
            ..NewTermOptions::default()
        };
        let server = Server::try_new_standalone(config.data_server_options, shards, term_options)?;
        Ok(Standalone { server })
    }

    /// The port that the public port listens on.
    #[must_use]
    pub fn public_port(&self) -> u16 {
        self.server.public_port()
    }

    /// The address of the public port on the local host, as Go's
    /// `ServiceAddr`.
    #[must_use]
    pub fn service_addr(&self) -> String {
        format!("localhost:{}", self.public_port())
    }

    /// Closes the server, as Go's `Close`, and waits for its threads to end.
    ///
    /// # Errors
    ///
    /// Those of [`Server::close`].
    pub fn close(self) -> Result<(), ThreadError> {
        self.server.close()
    }
}

/// Leads `shard` in a new term with `options`, as Go's `initializeShards`
/// does for each shard: the term after the shard's, with a replication
/// factor of one and the features of [`FEATURES`].
pub(crate) async fn lead_shard(
    shard: Rc<StandaloneShard>,
    options: NewTermOptions,
) -> Result<(), StartError> {
    let id = shard.shard();
    let led = async {
        let encoded = options.encode_to_vec();
        let view = NewTermOptionsView::decode_view(&encoded)
            .expect("checked: the options were just encoded");
        let leader = shard
            .get_or_create_leader(DEFAULT_NAMESPACE, Some(&view))
            .await?;
        let term = leader.term().wrapping_add(1);
        let new_term = NewTermRequest {
            shard: id,
            term,
            options: options.into(),
            ..NewTermRequest::default()
        }
        .encode_to_vec();
        let new_term = NewTermRequestView::decode_view(&new_term)
            .expect("checked: the request was just encoded");
        leader.new_term(&new_term).await?;
        let become_leader = BecomeLeaderRequest {
            shard: id,
            term,
            replication_factor: 1,
            features_supported: FEATURES.iter().map(|&feature| feature.into()).collect(),
            ..BecomeLeaderRequest::default()
        }
        .encode_to_vec();
        let become_leader = BecomeLeaderRequestView::decode_view(&become_leader)
            .expect("checked: the request was just encoded");
        leader.become_leader(&become_leader, pending()).await?;
        Ok::<_, DirectorError>(())
    };
    led.await.map_err(|error| StartError::Lead {
        shard: id,
        source: error.into(),
    })
}
