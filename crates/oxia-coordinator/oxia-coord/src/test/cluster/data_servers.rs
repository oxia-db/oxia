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

use oxia_coord_metadata::error::MetadataError;
use oxia_proto::io::oxia::proto::v1::{DataServerState, ShardMetadata};

use super::*;
use crate::cluster::tests::fixtures::{
    Fixture, config, namespace, server, settle, shard, status, with_data_servers,
};

const RUNNING: DataServerState = DataServerState::DATA_SERVER_STATE_RUNNING;
const DRAINING: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINING;
const DRAINED: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINED;

/// A confirmed drain removes the data server from the status, and from the pending deletions of its copies. One
/// that is in the configuration, or still drains, stays, and one that isn't known is an error.
#[compio::test]
async fn test_runtime_drained_data_server() {
    let shard = ShardMetadata {
        pending_delete_shard_nodes: vec![server("drained")],
        ..shard(&["draining"])
    };
    let status = with_data_servers(
        status(&[("ns", &[(0, shard)])]),
        &[
            ("s1", RUNNING),
            ("draining", DRAINING),
            ("drained", DRAINED),
        ],
    );
    let fixture = Fixture::new(config(&["s1"], &[namespace("ns", 1, 1)]), status).await;
    let leader = fixture.lead().await;

    let error = leader.confirm_drained("s1").await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::DataServerConfigured(_)),
        "{error}"
    );
    assert_eq!(
        error.to_string(),
        "data server \"s1\" is in the configuration"
    );
    let error = leader.confirm_drained("draining").await.unwrap_err();
    let is_draining = matches!(
        error,
        CoordinatorError::MetadataFailed(MetadataError::DataServerNotDrained { .. })
    );
    assert!(is_draining, "{error}");
    for name in ["unknown", "drained"] {
        if name == "drained" {
            leader.confirm_drained(name).await.unwrap();
            let status = fixture.status().await;
            assert!(!status.data_servers.contains_key(name));
            let shard = &status.namespaces["ns"].shards[&0];
            assert!(shard.pending_delete_shard_nodes.is_empty());
        }
        let error = leader.confirm_drained(name).await.unwrap_err();
        let is_missing = matches!(
            error,
            CoordinatorError::MetadataFailed(MetadataError::DataServerMissing(_))
        );
        assert!(is_missing, "{error}");
    }
    leader.close().await;
}

/// The configuration may have it again, for all that is known, while it can't be read.
#[compio::test]
async fn test_runtime_drained_data_server_returns_metadata_errors() {
    let status = with_data_servers(status(&[]), &[("drained", DRAINED)]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let leader = fixture.lead_without_config().await;
    let error = leader.confirm_drained("drained").await.unwrap_err();
    let is_unread = matches!(
        error,
        CoordinatorError::MetadataFailed(MetadataError::DocumentInvalid { .. })
    );
    assert!(is_unread, "{error}");

    fixture.faults.is_config_broken.set(false);
    // As the reconciler does, which tries again until it can
    leader.metadata.current_config().await.unwrap();
    settle().await;
    fixture.faults.status_stores.set(1);
    let error = leader.confirm_drained("drained").await.unwrap_err();
    assert_eq!(error.to_string(), "store failure");
    assert!(fixture.status().await.data_servers.contains_key("drained"));
    leader.close().await;
}
