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

use std::io::ErrorKind;

use oxia_auth::AuthOptions;
use oxia_logging::LogOptions;
use oxia_metrics::MetricOptions;
use oxia_rpc::server::GrpcPortConfig;
use oxia_tls::TlsOptions;
use oxia_yaml::CodecError;

use super::super::tests::read;
use super::*;
use crate::config::{FileConfig, KubernetesConfig};

/// The case of Go's `TestCoordinator_ConfigurationLoading`, in `cmd/coordinator`: every key that the
/// file sets, and the defaults of the others. The keys of `raft` are ignored.
#[test]
fn test_config_read() {
    let yaml = r#"
server:
  public:
    bindAddress: "0.0.0.0:6643"
    auth:
      provider: "oidc"
      providerParams: "{}"
  internal:
    bindAddress: "0.0.0.0:6645"
    tls:
      certFile: "/path/to/internal-cert.pem"
      keyFile: "/path/to/internal-key.pem"
controller:
  tls:
    certFile: "/path/to/controller-cert.pem"
    keyFile: "/path/to/controller-key.pem"
metadata:
  name: "coordinator-0"
  providerName: "configmap"
  file:
    dir: "/data"
  kubernetes:
    namespace: "oxia-system"
    statusName: "cluster-status"
    configName: "cluster-config"
  raft:
    bootstrapNodes:
      - "node1:6645"
      - "node2:6645"
    address: "node1:6645"
    dataDir: "/data/raft"
observability:
  metric:
    bindAddress: "0.0.0.0:9090"
  log:
    level: "debug"
"#;

    let config = read(yaml, Config::default()).unwrap();

    let tls = |cert: &str, key: &str| TlsOptions {
        cert_file: cert.to_owned(),
        key_file: key.to_owned(),
        ..TlsOptions::default()
    };
    let expected = Config {
        server: ServerConfig {
            public: GrpcPortConfig {
                bind_address: "0.0.0.0:6643".to_owned(),
                auth: AuthOptions {
                    enabled: None,
                    provider: "oidc".to_owned(),
                    provider_params: "{}".to_owned(),
                },
                tls: TlsOptions::default(),
            },
            internal: GrpcPortConfig {
                bind_address: "0.0.0.0:6645".to_owned(),
                auth: AuthOptions::default(),
                tls: tls("/path/to/internal-cert.pem", "/path/to/internal-key.pem"),
            },
        },
        controller: ControllerConfig {
            tls: tls(
                "/path/to/controller-cert.pem",
                "/path/to/controller-key.pem",
            ),
        },
        metadata: MetadataConfig {
            name: "coordinator-0".to_owned(),
            provider_name: "configmap".to_owned(),
            file: FileConfig {
                dir: "/data".into(),
                status_name: "cluster-status.json".into(),
                config_name: "cluster.yaml".into(),
            },
            kubernetes: KubernetesConfig {
                namespace: "oxia-system".to_owned(),
                status_name: "cluster-status".to_owned(),
                config_name: "cluster-config".to_owned(),
            },
        },
        observability: ObservabilityConfig {
            metric: MetricOptions {
                enabled: None,
                bind_address: "0.0.0.0:9090".to_owned(),
                tls: TlsOptions::default(),
            },
            log: LogOptions {
                level: "debug".to_owned(),
            },
        },
    };
    assert_eq!(config, expected);
    // A complete configuration stays as it is
    assert_eq!(config.clone().complete().unwrap(), config);
}

/// The case of Go's `TestCoordinator_ConfigurationWithDefaults`, in `cmd/coordinator`.
#[test]
fn test_config_read_fills_defaults() {
    let yaml = "
server:
  public:
    bindAddress: 0.0.0.0:7000
metadata:
  providerName: memory
";

    let config = read(yaml, Config::default()).unwrap();

    assert_eq!(config.server.public.bind_address, "0.0.0.0:7000");
    assert_eq!(config.server.internal.bind_address, "0.0.0.0:6649");
    assert_eq!(config.observability.metric.bind_address, "0.0.0.0:8080");
    assert_eq!(config.observability.log.level, "info");
    assert_eq!(config.controller, ControllerConfig::default());
    // The name of the host
    assert!(!config.metadata.name.is_empty());
}

/// The case of Go's `TestCoordinator_EmptyConfigFile`, in `cmd/coordinator`: the flags say the rest. A
/// section with nothing under it is one that isn't set.
#[test]
fn test_config_read_empty_file() {
    let mut flags = Config::default();
    flags.metadata.provider_name = "memory".to_owned();

    let config = read("", flags.clone()).unwrap();

    assert_eq!(config.server.public.bind_address, "0.0.0.0:6651");
    assert_eq!(config.metadata.provider_name, "memory");
    let empty = "server:\ncontroller:\nmetadata:\nobservability:\n";
    assert_eq!(read(empty, flags.clone()).unwrap(), config);
    let empty = "server:\n  public:\n  internal:\nmetadata:\n  kubernetes:\n";
    assert_eq!(read(empty, flags).unwrap(), config);
}

/// The case of Go's `TestCoordinator_ConfigFileNotFound`, in `cmd/coordinator`.
#[test]
fn test_config_read_file_not_found() {
    let error = Config::read(Path::new("/nonexistent/config.yaml"), Config::default()).unwrap_err();

    let CoordinatorError::FileInvalid(CodecError::Read { source, .. }) = &error else {
        panic!("{error:?}");
    };
    assert_eq!(source.kind(), ErrorKind::NotFound);
}

/// The case of Go's `TestCoordinator_InvalidYAML`, in `cmd/coordinator`.
#[test]
fn test_config_read_invalid_yaml() {
    let yaml = "
server:
  public: [invalid yaml syntax
";

    let error = read(yaml, Config::default()).unwrap_err();

    assert!(
        matches!(
            error,
            CoordinatorError::FileInvalid(CodecError::Parse { .. })
        ),
        "{error:?}"
    );
}

/// A key from before Oxia 0.17 is refused, whatever it has, and with those that replace it too: ignored, its
/// port would open without the TLS that the file asks for, or another place would have the metadata.
#[test]
fn test_config_read_refuses_removed_keys() {
    let mut flags = Config::default();
    flags.metadata.provider_name = "memory".to_owned();
    for (yaml, key, replacement) in [
        (
            "server: { admin: { tls: { certFile: cert.pem } }, public: {} }",
            "server.admin",
            "server.public",
        ),
        ("server:\n  admin:\n", "server.admin", "server.public"),
        // By an alias of the YAML
        (
            "other: &base { admin: {} }\nserver:\n  <<: *base\n",
            "server.admin",
            "server.public",
        ),
        (
            "cluster: { configPath: 'configmap:oxia/config' }",
            "cluster.configPath",
            "metadata.kubernetes.configName",
        ),
        (
            "metadata: { kubernetes: { configMapName: status } }",
            "metadata.kubernetes.configMapName",
            "metadata.kubernetes.statusName",
        ),
        (
            "metadata: { file: { path: data/status.json } }",
            "metadata.file.path",
            "metadata.file.statusName",
        ),
    ] {
        let error = read(yaml, flags.clone()).unwrap_err();
        assert!(
            matches!(&error, CoordinatorError::KeyRemoved { key: removed, .. } if *removed == key),
            "{yaml}: {error:?}"
        );
        let error = error.to_string();
        let expected = format!("the key {key} was removed from the configuration: set ");
        assert!(
            error.starts_with(&expected) && error.contains(replacement),
            "{error}"
        );
    }
    // Any other key that isn't known is ignored, as in Go
    for yaml in ["admin: {}", "cluster: {}", "server: [a]\nadmin: 1\n"] {
        let refused = read(yaml, flags.clone()).err();
        let is_removed = matches!(refused, Some(CoordinatorError::KeyRemoved { .. }));
        assert!(!is_removed, "{yaml}");
    }
}

/// The file that a Helm chart for this coordinator makes.
#[test]
fn test_config_read_helm_chart() {
    let config = read(
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/testdata/config/helm.yaml"
        )),
        Config::default(),
    )
    .unwrap();

    assert_eq!(config.server.public.bind_address, "0.0.0.0:6651");
    assert_eq!(config.server.internal.bind_address, "0.0.0.0:6650");
    assert_eq!(config.metadata.provider_name, "configmap");
    let expected = KubernetesConfig {
        namespace: "oxia-ns".to_owned(),
        status_name: "oxia-status".to_owned(),
        config_name: "oxia-coordinator".to_owned(),
    };
    assert_eq!(config.metadata.kubernetes, expected);
    assert!(!config.controller.tls.is_enabled());
    let metric = &config.observability.metric;
    assert_eq!(metric.enabled, Some(true));
    assert_eq!(metric.bind_address, "0.0.0.0:8081");
    assert_eq!(config.observability.log.level, "info");

    // With the TLS of the data servers' internal port, the same but for the connections to them
    let with_tls = read(
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/testdata/config/helm-tls.yaml"
        )),
        Config::default(),
    )
    .unwrap();
    let mut expected = config;
    expected.controller.tls = TlsOptions {
        enabled: Some(true),
        cert_file: "/etc/oxia/tls/tls.crt".to_owned(),
        key_file: "/etc/oxia/tls/tls.key".to_owned(),
        trusted_ca_file: "/etc/oxia/tls/ca.crt".to_owned(),
        ..TlsOptions::default()
    };
    assert_eq!(with_tls, expected);
}

/// Each key, whatever its section, takes the value of the flags when the file doesn't set it, and keeps
/// its own when it does.
#[test]
fn test_config_merge() {
    let set = every_key("set", true);

    let mut merged = Config::default();
    merged.merge(set.clone());
    assert_eq!(merged, set);

    merged.merge(every_key("other", false));
    assert_eq!(merged, set);

    merged.merge(Config::default());
    assert_eq!(merged, set);
}

/// A configuration with a value for every key, which no two keys of a type share but the booleans. It
/// names every field, so a new one goes here too.
fn every_key(name: &str, set: bool) -> Config {
    let tls = |port: &str| TlsOptions {
        enabled: Some(set),
        cert_file: format!("{name}-{port}-cert"),
        ..TlsOptions::default()
    };
    let port = |port: &str| GrpcPortConfig {
        bind_address: format!("{name}-{port}-address"),
        auth: AuthOptions {
            enabled: Some(set),
            provider: format!("{name}-{port}-provider"),
            provider_params: format!("{name}-{port}-params"),
        },
        tls: tls(port),
    };
    Config {
        server: ServerConfig {
            public: port("public"),
            internal: port("internal"),
        },
        controller: ControllerConfig {
            tls: tls("controller"),
        },
        metadata: MetadataConfig {
            name: format!("{name}-name"),
            provider_name: format!("{name}-provider"),
            file: FileConfig {
                dir: format!("{name}-dir").into(),
                status_name: format!("{name}-status").into(),
                config_name: format!("{name}-config").into(),
            },
            kubernetes: KubernetesConfig {
                namespace: format!("{name}-namespace"),
                status_name: format!("{name}-status"),
                config_name: format!("{name}-config"),
            },
        },
        observability: ObservabilityConfig {
            metric: MetricOptions {
                enabled: Some(set),
                bind_address: format!("{name}-metric-address"),
                tls: tls("metric"),
            },
            log: LogOptions {
                level: format!("{name}-level"),
            },
        },
    }
}
