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

use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, ClusterStatus};
use oxia_tls::tests::TempDir;

use super::*;

const NAME: &str = "coordinator-0";

/// The configuration refuses such a name before anyone asks for its provider, but in a build for the
/// simulation, which has no Kubernetes.
#[test]
fn test_configured_provider_that_is_missing() {
    let config = MetadataConfig {
        provider_name: "etcd".to_owned(),
        ..MetadataConfig::default()
    };
    let error = ConfiguredProvider::try_new(CancellationToken::new(), &config).unwrap_err();
    let expected = "this build has no metadata provider \"etcd\"";
    assert_eq!(error.to_string(), expected);
}

#[compio::test]
async fn test_configured_provider_in_memory() {
    let config = MetadataConfig {
        name: NAME.to_owned(),
        provider_name: PROVIDER_MEMORY.to_owned(),
        ..MetadataConfig::default()
    };
    let provider = ConfiguredProvider::try_new(CancellationToken::new(), &config).unwrap();
    assert_eq!(provider.leader(), None);
    provider.become_leader().await.unwrap();
    assert_eq!(provider.leader().as_deref(), Some(NAME));
    let status = ClusterStatus::default();
    let stored = provider.store(&status, &Version::Missing).await.unwrap();
    let loaded = provider.load::<ClusterStatus>().await.unwrap();
    assert_eq!((loaded.document, loaded.version), (status, stored));
    provider.close().await;
    provider.leadership_lost().await;
}

/// Each call goes to the provider on Kubernetes: here nothing listens where its API server is.
#[cfg(not(compio_sim))]
#[compio::test]
async fn test_configured_provider_on_kubernetes() {
    use oxia_tls::tests::Authority;

    let dir = TempDir::new("configured-provider");
    let server = ApiServer {
        address: "https://127.0.0.1:1".to_owned(),
        ca_file: dir.write("ca.crt", &Authority::new("kubernetes").pem),
        token_file: dir.write("token", "secret").into(),
    };
    let config = KubernetesConfig {
        namespace: "oxia".to_owned(),
        status_name: "status".to_owned(),
        config_name: "config".to_owned(),
    };
    let ctx = CancellationToken::new();
    let provider = KubernetesProvider::try_new(ctx.clone(), server, &config, NAME).unwrap();
    let provider = ConfiguredProvider::Kubernetes(provider);

    provider.load::<ClusterStatus>().await.unwrap_err();
    let status = ClusterStatus::default();
    let stored = provider.store(&status, &Version::Missing).await;
    stored.unwrap_err();
    assert_eq!(provider.leader(), None);
    // It doesn't lead
    provider.leadership_lost().await;
    let changed = oxia_rt::timeout(
        std::time::Duration::from_millis(5),
        provider.config_changed(),
    );
    let _ = changed.await;
    let (led, ()) = tokio::join!(provider.become_leader(), async { ctx.cancel() });
    assert!(matches!(led, Err(MetadataError::Closed)), "{led:?}");
    provider.close().await;
}

/// Each call goes to the provider that the configuration names, which keeps the files that it names.
#[compio::test]
async fn test_configured_provider_in_files() {
    let dir = TempDir::new("configured-provider-files");
    for provider_name in [PROVIDER_FILE, PROVIDER_MEMORY] {
        let mut config = MetadataConfig {
            name: NAME.to_owned(),
            provider_name: provider_name.to_owned(),
            ..MetadataConfig::default()
        };
        config.file.dir = dir.path("").into();
        config.file.status_name = "status.json".into();
        config.file.config_name = "cluster.yaml".into();
        let provider = ConfiguredProvider::try_new(CancellationToken::new(), &config).unwrap();
        provider.become_leader().await.unwrap();
        assert_eq!(provider.leader().as_deref(), Some(NAME));
        let config = ClusterConfiguration::default();
        let (stored, ()) = tokio::join!(
            provider.store(&config, &Version::Missing),
            provider.config_changed()
        );
        let loaded = provider.load::<ClusterConfiguration>().await.unwrap();
        assert_eq!((loaded.document, loaded.version), (config, stored.unwrap()));
        provider.close().await;
        provider.leadership_lost().await;
    }
    for name in ["status.json", "cluster.yaml"] {
        assert!(std::fs::exists(dir.path(name)).unwrap(), "{name}");
    }
}

#[cfg(not(compio_sim))]
#[test]
fn test_configured_provider_outside_of_a_pod() {
    let config = MetadataConfig {
        provider_name: PROVIDER_CONFIGMAP.to_owned(),
        ..MetadataConfig::default()
    };
    let error = ConfiguredProvider::try_new(CancellationToken::new(), &config).unwrap_err();
    assert!(error.to_string().contains("no Kubernetes here"), "{error}");
}
