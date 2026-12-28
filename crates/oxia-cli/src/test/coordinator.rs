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

use std::fs;
use std::path::PathBuf;

use clap::Parser;
use oxia_coordinator::config::{FileConfig, KubernetesConfig, PROVIDER_CONFIGMAP};

use super::*;

/// Every key that a flag has, with values that aren't the defaults.
const CONFIG: &str = r#"
cluster: { configPath: "clusters/config.yaml" }
server:
  public: { bindAddress: "127.0.0.1:1" }
  internal:
    bindAddress: "127.0.0.1:2"
    tls: { certFile: "cert", keyFile: "key", minVersion: 0x0303, maxVersion: 0x0304,
      trustedCaFile: "ca", insecureSkipVerify: true, clientAuth: true }
controller:
  tls: { certFile: "peer-cert", keyFile: "peer-key", minVersion: 0x0303, maxVersion: 0x0304,
    trustedCaFile: "peer-ca", insecureSkipVerify: true, serverName: "peer" }
metadata:
  providerName: "memory"
  file: { statusName: "clusters/status.json" }
  kubernetes: { namespace: "oxia", statusName: "status" }
observability:
  metric: { bindAddress: "127.0.0.1:3" }
"#;

/// The flags of [`CONFIG`].
const FLAGS: &[&str] = &[
    "--cconfig=clusters/config.yaml",
    "--public-addr=127.0.0.1:1",
    "--internal-addr=127.0.0.1:2",
    "--metrics-addr=127.0.0.1:3",
    "--metadata=memory",
    "--file-clusters-status-path=clusters/status.json",
    "--k8s-namespace=oxia",
    "--k8s-configmap-name=status",
    "--tls-cert-file=cert",
    "--tls-key-file=key",
    "--tls-min-version=0x0303",
    "--tls-max-version=0x0304",
    "--tls-trusted-ca-file=ca",
    "--tls-insecure-skip-verify",
    "--tls-client-auth",
    "--peer-tls-cert-file=peer-cert",
    "--peer-tls-key-file=peer-key",
    "--peer-tls-min-version=0x0303",
    "--peer-tls-max-version=0x0304",
    "--peer-tls-trusted-ca-file=peer-ca",
    "--peer-tls-insecure-skip-verify",
    "--peer-tls-server-name=peer",
];

#[derive(Debug, Parser)]
#[command(name = "oxia-rs")]
enum Root {
    Coordinator(Cmd),
}

fn parse(args: &[&str]) -> Cmd {
    let args = ["oxia-rs", "coordinator"]
        .into_iter()
        .chain(args.iter().copied());
    let Root::Coordinator(cmd) = Root::try_parse_from(args).unwrap();
    cmd
}

/// Those of Go's flags: files, in the working directory.
#[test]
fn test_coordinator_defaults() {
    let config = parse(&[]).flags().complete().unwrap();

    let mut defaults = Config::default();
    defaults.metadata.provider_name = "file".to_owned();
    defaults.metadata.file.status_name = "data/cluster-status.json".into();
    assert_eq!(config, defaults.complete().unwrap());
    assert_eq!(
        config.metadata.file.config_name.to_str(),
        Some("cluster.yaml")
    );
}

/// Go's `TestCoordinator_CommandLineFlags` too. Each flag sets the value of its key of the configuration
/// file. With both, the file wins, and the flags give what it leaves out.
#[test]
fn test_coordinator_command_line_flags() {
    let file = |name: &str, content: &str| {
        let name = format!("oxia-rs-coordinator-{name}-{}.yaml", std::process::id());
        let file = TempFile(std::env::temp_dir().join(name));
        fs::write(&file.0, content).unwrap();
        file
    };
    let written = file("flags", CONFIG);
    let expected = Config::read(&written.0, Config::default()).unwrap();
    assert_eq!(parse(FLAGS).flags().complete().unwrap(), expected);

    let empty = file("empty", "");
    let config = Config::read(&empty.0, parse(FLAGS).flags());
    assert_eq!(config.unwrap(), expected);

    // The flags of other values than those of the file
    let others: Vec<String> = FLAGS
        .iter()
        .map(|flag| match flag.split_once('=') {
            Some((flag, value)) if value.starts_with("0x") => format!("{flag}=0x0305"),
            Some((flag, _)) => format!("{flag}=other"),
            None => format!("{flag}=false"),
        })
        .collect();
    let others: Vec<&str> = others.iter().map(String::as_str).collect();
    let flags = parse(&others).flags();
    assert_ne!(flags, expected);
    assert_eq!(Config::read(&written.0, flags).unwrap(), expected);
}

/// The former names of the flags are taken as the new ones.
#[test]
fn test_coordinator_deprecated_flags() {
    for flag in ["-a", "--admin-addr", "-p", "--public-addr"] {
        let config = parse(&[flag, "127.0.0.1:7000"]).flags();
        assert_eq!(config.server.public.bind_address, "127.0.0.1:7000");
    }
    for flag in ["-f", "--conf", "--cconfig"] {
        let config = parse(&[flag, "clusters/config.yaml"]).flags();
        let file = config.complete().unwrap().metadata.file;
        let expected = FileConfig {
            dir: PathBuf::new(),
            status_name: "data/cluster-status.json".into(),
            config_name: "clusters/config.yaml".into(),
        };
        assert_eq!(file, expected, "{flag}");
    }
}

/// The command line of the Helm chart, with the file that it makes, and the flags of the profiler.
#[test]
fn test_coordinator_of_the_helm_chart() {
    let file = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../oxia-coordination/oxia-coordinator/testdata/config/helm.yaml"
    );
    let cmd = parse(&[
        "--sconfig",
        file,
        "--cconfig=configmap:oxia-ns/oxia-coordinator",
    ]);

    let config = Config::read(cmd.sconfig.as_ref().unwrap(), cmd.flags()).unwrap();

    assert_eq!(config.metadata.provider_name, PROVIDER_CONFIGMAP);
    let expected = KubernetesConfig {
        namespace: "oxia-ns".to_owned(),
        status_name: "oxia-status".to_owned(),
        config_name: "oxia-coordinator".to_owned(),
    };
    assert_eq!(config.metadata.kubernetes, expected);
    assert_eq!(config.server.public.bind_address, "0.0.0.0:6651");
    assert_eq!(config.server.internal.bind_address, "0.0.0.0:6650");
    let metric = &config.observability.metric;
    assert_eq!(metric.bind_address, "0.0.0.0:8081");
}

#[compio::test]
async fn test_exec_returns_validation_error() {
    let mut out = Vec::new();
    let cmd = parse(&["--metadata", "invalid-provider"]);
    let error = cmd.exec(Some(&mut out)).await.unwrap_err().to_string();
    assert!(error.contains("must be one of"), "{error}");
    // No banner for a configuration that is refused, as in Go
    assert!(out.is_empty());
}

/// A file, removed after the test.
struct TempFile(PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
