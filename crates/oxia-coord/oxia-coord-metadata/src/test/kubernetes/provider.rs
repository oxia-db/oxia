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

use std::time::Duration;

use oxia_metrics::gather;
use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, ClusterStatus, DataServerIdentity};
use oxia_rt::{spawn, timeout};
use serde_json::{Value, json};

use super::*;
use crate::Metadata;
use crate::kubernetes::tests::{FakeApi, Fault, config, eventually};

const GET_LEASE: &str = "GET /apis/coordination.k8s.io/v1/namespaces/ns/leases/status";

fn provider(api: &FakeApi, name: &str) -> Rc<KubernetesProvider> {
    let ctx = CancellationToken::new();
    let provider = KubernetesProvider::try_new(ctx, api.server.clone(), &config(), name);
    Rc::new(provider.unwrap())
}

/// Closes `provider`, whose last owner is the test, then its server.
async fn close(provider: Rc<KubernetesProvider>, api: FakeApi) {
    provider.close().await;
    drop(provider);
    api.close().await;
}

/// A configuration with the given number of servers.
fn configuration(servers: usize) -> ClusterConfiguration {
    let servers = (0..servers).map(|server| DataServerIdentity {
        public: format!("server-{server}:6648"),
        internal: format!("server-{server}:6649"),
        ..DataServerIdentity::default()
    });
    ClusterConfiguration {
        servers: servers.collect(),
        ..ClusterConfiguration::default()
    }
}

/// The data of the `ConfigMap` of a configuration with the given number of servers.
fn data(servers: usize) -> Value {
    json!({ "config.yaml": configuration(servers).to_yaml().unwrap() })
}

async fn load(
    provider: &KubernetesProvider,
) -> Result<Versioned<ClusterConfiguration>, MetadataError> {
    provider.load().await
}

async fn require_servers(provider: &KubernetesProvider, servers: usize) -> Version {
    let loaded = load(provider).await.unwrap();
    assert_eq!(loaded.document, configuration(servers));
    loaded.version
}

fn assert_gone<T: std::fmt::Debug>(result: Result<T, MetadataError>) {
    let gone = MetadataError::DocumentGone(DocumentKind::Configuration);
    assert_eq!(result.unwrap_err().to_string(), gone.to_string());
}

fn assert_outdated<T: std::fmt::Debug>(result: Result<T, MetadataError>) {
    let outdated = MetadataError::VersionOutdated(DocumentKind::Configuration);
    assert_eq!(result.unwrap_err().to_string(), outdated.to_string());
}

/// Go's TestProviderUsesConfiguredCoordinatorName.
#[compio::test]
async fn test_provider_uses_configured_coordinator_name() {
    let api = FakeApi::start().await;
    let provider = provider(&api, " coordinator-0\n");
    provider.become_leader().await.unwrap();
    assert_eq!(
        api.lease("status")["spec"]["holderIdentity"],
        "coordinator-0"
    );
    close(provider, api).await;
}

/// Go's TestProviderWaitToBecomeLeaderRejectsEmptyCoordinatorName.
#[compio::test]
async fn test_provider_wait_to_become_leader_rejects_empty_coordinator_name() {
    let api = FakeApi::start().await;
    let provider = provider(&api, " ");
    let error = provider.become_leader().await.unwrap_err();
    assert!(error.to_string().contains("needs a name"), "{error}");
    close(provider, api).await;
}

/// Go's TestProviderGetLeaderNameUsesLeaderElector.
#[compio::test]
async fn test_provider_get_leader_name_uses_leader_elector() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    provider.become_leader().await.unwrap();
    assert_eq!(provider.leader().unwrap(), "coordinator-0");
    // It leads already
    provider.become_leader().await.unwrap();
    assert_eq!(api.requests(GET_LEASE), 1);
    close(provider, api).await;
}

/// Go's TestProviderGetLeaderNameUnavailable.
#[compio::test]
async fn test_provider_get_leader_name_unavailable() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    assert_eq!(provider.leader(), None);
    // It doesn't lead
    provider.leadership_lost().await;
    close(provider, api).await;
}

/// Go's TestProviderReloadKeepsLoadedDocumentUntilConfigMapIsRestored: the operators manage the
/// `ConfigMap` of the configuration, e.g. with Helm. `kubectl replace --force`, and `kubectl delete`
/// followed by `kubectl apply`, delete it before they create it again, and an edit can remove its key.
#[compio::test]
async fn test_provider_reload_keeps_loaded_document_until_config_map_is_restored() {
    let api = FakeApi::start().await;
    api.put_config_map("config", data(1));
    let provider = provider(&api, "coordinator-0");
    require_servers(&provider, 1).await;

    api.delete_config_map("config");
    assert_gone(load(&provider).await);
    api.put_config_map("config", data(2));
    require_servers(&provider, 2).await;

    api.put_config_map("config", json!({}));
    assert_gone(load(&provider).await);
    api.put_config_map("config", data(3));
    require_servers(&provider, 3).await;
    close(provider, api).await;
}

/// Go's TestProviderReloadKeepsStoredDocumentUntilConfigMapIsRestored: a `ConfigMap` that the coordinator
/// created, e.g. from its initial cluster configuration, is kept in the same way.
#[compio::test]
async fn test_provider_reload_keeps_stored_document_until_config_map_is_restored() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    provider
        .store(&configuration(1), &Version::Missing)
        .await
        .unwrap();

    api.delete_config_map("config");
    assert_gone(load(&provider).await);
    api.put_config_map("config", data(2));
    require_servers(&provider, 2).await;
    close(provider, api).await;
}

#[compio::test]
async fn test_provider_loads_a_missing_document_as_an_empty_one() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    let missing = Versioned {
        document: ClusterConfiguration::default(),
        version: Version::Missing,
    };
    assert_eq!(load(&provider).await.unwrap(), missing);
    // Without its key
    api.put_config_map("config", json!({"other": "a: 1"}));
    assert_eq!(load(&provider).await.unwrap(), missing);
    close(provider, api).await;
}

/// Go's TestProviderLoadReturnsGetError.
#[compio::test]
async fn test_provider_load_returns_get_error() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    api.fail(|_| Some(Fault::Answer(500, r#"{"message": "get failure"}"#)));
    let error = load(&provider).await.unwrap_err();
    assert!(error.to_string().contains("get failure"), "{error}");
    close(provider, api).await;
}

/// Go's TestProviderLoadPanicsOnUndecodableDocument: here it is an error, which neither serves the
/// document nor takes it for a missing one.
#[compio::test]
async fn test_provider_load_fails_on_undecodable_document() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    for yaml in ["servers: [unterminated", ""] {
        api.put_config_map("config", json!({ "config.yaml": yaml }));
        let error = load(&provider).await.unwrap_err();
        assert!(
            matches!(error, MetadataError::DocumentInvalid { .. }),
            "{error}"
        );
    }
    api.delete_config_map("config");
    assert_gone(load(&provider).await);
    close(provider, api).await;
}

/// Go's TestProviderReportsMetadataSize, of the status, whose size Go's gauge shows. The metrics
/// are those of the process: every test that stores a status stores this one.
#[compio::test]
async fn test_provider_reports_metadata_size() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    let status = status();
    let version = provider.store(&status, &Version::Missing).await.unwrap();
    let size = status.to_yaml().unwrap().len();
    let series = "oxia_coordinator_metadata_size_bytes{otel_scope_name=\"oxia\"}";
    assert!(
        gather().contains(&format!("{series} {size}\n")),
        "{}",
        gather()
    );

    let loaded: Versioned<ClusterStatus> = provider.load().await.unwrap();
    assert_eq!((loaded.document, loaded.version), (status, version));
    assert_eq!(
        api.config_map("status")["data"].as_object().unwrap().len(),
        1
    );
    close(provider, api).await;
}

fn status() -> ClusterStatus {
    ClusterStatus {
        instance_id: "an-instance".to_owned(),
        ..ClusterStatus::default()
    }
}

/// The API server keeps the version of a `ConfigMap` that a store doesn't change. The first store of a leadership
/// changes it, also with the same status, and of the same coordinator, which was started again: a store of the last
/// leadership that comes later is outdated.
#[compio::test]
async fn test_provider_store_of_a_new_leadership_outdates_the_last_one() {
    let api = FakeApi::start().await;
    let last = provider(&api, "coordinator-0");
    last.become_leader().await.unwrap();
    let version = last.store(&status(), &Version::Missing).await.unwrap();
    let same = last.store(&status(), &version).await.unwrap();
    assert_eq!(same, version);

    let next = provider(&api, "coordinator-0");
    next.become_leader().await.unwrap();
    let taken_over = next.store(&status(), &version).await.unwrap();
    assert_ne!(taken_over, version);
    let config_map = api.config_map("status");
    let leadership = &config_map["metadata"]["annotations"][LEADERSHIP_ANNOTATION];
    assert!(leadership.as_str().unwrap().starts_with("coordinator-0/"));
    let late = last.store(&status(), &version).await;
    let outdated = MetadataError::VersionOutdated(DocumentKind::Status);
    assert_eq!(late.unwrap_err().to_string(), outdated.to_string());
    last.close().await;
    drop(last);
    close(next, api).await;
}

#[compio::test]
async fn test_provider_store_keeps_what_others_added() {
    let api = FakeApi::start().await;
    api.put_config_map(
        "config",
        json!({"config.yaml": data(1)["config.yaml"], "other": "x"}),
    );
    let provider = provider(&api, "coordinator-0");
    let first = require_servers(&provider, 1).await;
    let second = provider.store(&configuration(2), &first).await.unwrap();
    assert_ne!(first, second);
    assert_eq!(require_servers(&provider, 2).await, second);
    assert_eq!(api.config_map("config")["data"]["other"], "x");

    // Someone else stored it since
    assert_outdated(provider.store(&configuration(3), &first).await);
    require_servers(&provider, 2).await;
    close(provider, api).await;
}

/// Go's TestProviderStoreRejectsCreatingExistingConfigMap: another coordinator created it first.
#[compio::test]
async fn test_provider_store_rejects_creating_existing_config_map() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    api.put_config_map("config", data(1));
    assert_outdated(provider.store(&configuration(2), &Version::Missing).await);
    require_servers(&provider, 1).await;
    close(provider, api).await;
}

/// An apply without a version would replace any document.
#[compio::test]
async fn test_provider_store_needs_a_version() {
    let api = FakeApi::start().await;
    api.put_config_map("config", data(1));
    let provider = provider(&api, "coordinator-0");
    let empty = Version::Stored(String::new());
    assert_outdated(provider.store(&configuration(2), &empty).await);
    require_servers(&provider, 1).await;
    close(provider, api).await;
}

/// The API server creates a `ConfigMap` that an apply finds missing. The store has the whole document, so
/// it brings back what was deleted.
#[compio::test]
async fn test_provider_store_restores_a_deleted_config_map() {
    let api = FakeApi::start().await;
    api.put_config_map("config", data(1));
    let provider = provider(&api, "coordinator-0");
    let version = require_servers(&provider, 1).await;
    api.delete_config_map("config");
    let restored = provider.store(&configuration(2), &version).await.unwrap();
    assert_eq!(require_servers(&provider, 2).await, restored);

    // Go takes a 404 for an outdated version, and so does this provider
    api.fail(|_| Some(Fault::Answer(404, "")));
    assert_outdated(provider.store(&configuration(3), &restored).await);
    close(provider, api).await;
}

#[compio::test]
async fn test_provider_store_returns_the_error() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    api.fail(|_| {
        Some(Fault::Answer(
            422,
            r#"{"message": "Too long: may not be more than 1048576 bytes"}"#,
        ))
    });
    for version in [Version::Missing, Version::Stored("7".to_owned())] {
        let error = provider
            .store(&configuration(1), &version)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Too long"), "{error}");
    }
    close(provider, api).await;
}

/// Go's TestProviderSubscribeNotifiesStores, and what others change.
#[compio::test]
async fn test_provider_subscribe_notifies_stores() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    // The watch opens
    provider.config_changed().await;
    provider
        .store(&configuration(1), &Version::Missing)
        .await
        .unwrap();
    provider.config_changed().await;
    api.put_config_map("config", data(2));
    provider.config_changed().await;
    api.put_config_map("status", json!({}));
    let quiet = timeout(Duration::from_millis(50), provider.config_changed()).await;
    assert!(quiet.is_err());
    close(provider, api).await;
}

/// Go's TestProviderWaitToBecomeLeaderSignalsLeaseLoss: here to another, which takes no time.
#[compio::test]
async fn test_provider_wait_to_become_leader_signals_lease_loss() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    provider.become_leader().await.unwrap();
    let still = timeout(Duration::from_millis(50), provider.leadership_lost()).await;
    assert!(still.is_err());

    let other = json!({"holderIdentity": "coordinator-1", "leaseDurationSeconds": 1});
    api.put_lease("status", other);
    provider.leadership_lost().await;
    assert_eq!(provider.leader().unwrap(), "coordinator-1");

    // The same provider leads again
    provider.become_leader().await.unwrap();
    assert_eq!(provider.leader().unwrap(), "coordinator-0");
    close(provider, api).await;
}

/// Go's TestProviderWaitToBecomeLeaderObservesOtherLeader.
#[compio::test]
async fn test_provider_wait_to_become_leader_observes_other_leader() {
    let api = FakeApi::start().await;
    let other = json!({"holderIdentity": "coordinator-1", "leaseDurationSeconds": 15});
    api.put_lease("status", other);
    let provider = provider(&api, "coordinator-0");
    let waiting = {
        let provider = Rc::clone(&provider);
        spawn(async move { provider.become_leader().await })
    };
    eventually(|| provider.leader().as_deref() == Some("coordinator-1")).await;

    // The Lease is held by the other coordinator: closing ends the wait
    provider.close().await;
    assert!(matches!(waiting.await.unwrap(), Err(MetadataError::Closed)));
    assert_eq!(
        api.lease("status")["spec"]["holderIdentity"],
        "coordinator-1"
    );
    close(provider, api).await;
}

#[compio::test]
async fn test_provider_close_gives_up_the_lease() {
    let api = FakeApi::start().await;
    let leader = provider(&api, "coordinator-0");
    leader.become_leader().await.unwrap();
    leader.close().await;
    leader.leadership_lost().await;
    assert_eq!(leader.leader(), None);
    assert_eq!(api.lease("status")["spec"]["holderIdentity"], "");

    // It never touches the Lease again
    let looked = api.requests(GET_LEASE);
    let again = leader.become_leader().await;
    assert!(matches!(again, Err(MetadataError::Closed)));
    assert_eq!(api.requests(GET_LEASE), looked);
    close(leader, api).await;
}

#[compio::test]
async fn test_provider_gives_up_a_lease_that_it_gets_as_it_closes() {
    let api = FakeApi::start().await;
    let provider = provider(&api, "coordinator-0");
    let ctx = provider.tasks.ctx().clone();
    api.fail(move |request| {
        if request.starts_with("POST") {
            ctx.cancel();
        }
        None
    });
    let led = provider.become_leader().await;
    assert!(matches!(led, Err(MetadataError::Closed)));
    let lease = api.lease("status");
    assert_eq!(lease["spec"]["holderIdentity"], "", "{lease}");
    assert_eq!(provider.leader(), None);
    close(provider, api).await;
}

/// The name of a coordinator that was started again is in the Lease before it leads.
#[compio::test]
async fn test_provider_does_not_lead_by_its_name() {
    let api = FakeApi::start().await;
    api.put_lease("status", json!({"holderIdentity": "coordinator-0"}));
    let provider = provider(&api, "coordinator-0");
    api.fail(|request| request.starts_with("PUT").then_some(Fault::Answer(500, "")));
    let waiting = {
        let provider = Rc::clone(&provider);
        spawn(async move { provider.become_leader().await })
    };
    eventually(|| provider.election.holder().is_some()).await;
    assert_eq!(provider.leader(), None);
    provider.close().await;
    waiting.await.unwrap().unwrap_err();
    close(provider, api).await;
}

/// The `ConfigMap` of the status is there without its key, such as one that an operator made or emptied: a new
/// coordinator finds no status in it, and can't create it either. It says so, and doesn't try without a pause.
#[compio::test]
async fn test_provider_status_config_map_without_its_key() {
    let api = FakeApi::start().await;
    api.put_config_map("config", data(1));
    api.put_config_map("status", json!({}));
    let ctx = CancellationToken::new();
    let provider =
        KubernetesProvider::try_new(ctx.clone(), api.server.clone(), &config(), "coordinator-0");
    let metadata = Metadata::new(ctx, provider.unwrap(), "coordinator-0");
    let led = timeout(Duration::from_secs(10), metadata.become_leader());
    let error = led.await.expect("it ends").unwrap_err();
    assert!(matches!(
        error,
        MetadataError::VersionOutdated(DocumentKind::Status)
    ));
    assert_eq!(api.requests("POST /api/v1/namespaces/ns/configmaps"), 2);

    // Once it is deleted, the coordinator makes its own
    api.delete_config_map("status");
    metadata.become_leader().await.unwrap();
    metadata.close().await;
    api.close().await;
}
