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

use super::*;
use crate::DocumentKind;
use crate::metadata::tests::fixtures::{config, leader, put, standby, status, store_with};

/// A coordinator that takes over loads the configuration that it loaded before again.
#[compio::test]
async fn test_metadata_wait_to_become_leader_reloads_metadata() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, _) = standby(&store);
    assert_eq!(*metadata.config().await.unwrap(), config());

    let mut newer_config = config();
    newer_config.namespaces.clear();
    put(&store, &newer_config).await;

    metadata.become_leader().await.unwrap();
    assert_eq!(*metadata.config().await.unwrap(), newer_config);
    assert_eq!(metadata.leader().as_deref(), Some("coordinator-0"));
    metadata.close().await;
}

/// Go's test of the same name, and its TestMetadataWaitToBecomeLeaderFailsWhenLoadFails.
#[compio::test]
async fn test_metadata_wait_to_become_leader_fails_when_reload_fails() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = standby(&store);
    // Whatever it loaded before is outdated
    metadata.config().await.unwrap();
    faults.fail_loads(DocumentKind::Configuration);
    let error = metadata.become_leader().await.unwrap_err();
    assert_eq!(error.to_string(), "load failure");

    faults.load.take();
    metadata.become_leader().await.unwrap();
    metadata.close().await;
}

/// An operator broke the configuration, and the leader died: the next one goes on with the last one that it
/// could read, and doesn't lead without one.
#[compio::test]
async fn test_metadata_become_leader_with_an_invalid_configuration() {
    let store = store_with(Some(config()), Some(status())).await;
    let invalid = MetadataError::DocumentInvalid {
        kind: DocumentKind::Configuration,
        reason: "typo".to_owned(),
    };
    let (metadata, faults) = standby(&store);
    metadata.config().await.unwrap();
    faults
        .load
        .replace(Some((DocumentKind::Configuration, invalid.clone())));
    metadata.become_leader().await.unwrap();
    assert_eq!(*metadata.config().await.unwrap(), config());
    // It may lack what was added since, for which it says that it isn't the stored one
    assert!(!metadata.is_config_current());
    let error = metadata.current_config().await.unwrap_err();
    assert!(
        matches!(error, MetadataError::DocumentInvalid { .. }),
        "{error}"
    );
    metadata.close().await;

    let (metadata, faults) = standby(&store);
    faults
        .load
        .replace(Some((DocumentKind::Configuration, invalid)));
    let error = metadata.become_leader().await.unwrap_err();
    assert!(
        matches!(error, MetadataError::DocumentInvalid { .. }),
        "{error}"
    );
    metadata.close().await;
}

/// What Go's process ends for: the coordinator goes back to waiting, and can lead again.
#[compio::test]
async fn test_metadata_leads_again_after_leadership_loss() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, _) = standby(&store);
    // It doesn't lead yet
    metadata.leadership_lost().await;
    metadata.become_leader().await.unwrap();
    store.revoke_leadership();
    metadata.leadership_lost().await;
    assert_eq!(metadata.leader(), None);
    // What it reads is what a standby answers with
    metadata.config().await.unwrap();

    metadata.become_leader().await.unwrap();
    assert_eq!(metadata.leader().as_deref(), Some("coordinator-0"));
    metadata.close().await;
}

/// Once the metadata closes, nothing is loaded, and another coordinator can lead.
#[compio::test]
async fn test_metadata_gives_up_once_closed() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, _) = leader(&store).await;
    metadata.close().await;
    metadata.leadership_lost().await;

    let (closed, _) = standby(&store);
    closed.close().await;
    assert!(matches!(
        closed.config().await.unwrap_err(),
        MetadataError::Closed
    ));

    let (next, _) = leader(&store).await;
    assert_eq!(next.leader().as_deref(), Some("coordinator-0"));
    next.close().await;
}
