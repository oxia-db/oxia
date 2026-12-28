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

use std::io::{Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use oxia_error::Code;
use oxia_metadata::{MemoryProvider, MetadataProvider};
use oxia_metrics::MetricOptions;
use oxia_proto::io::oxia::proto::v1::{
    ClusterStatus, CreateNamespaceRequest, CreateNamespaceResponse, Namespace,
};
use oxia_tls::TlsOptions;

use crate::config::{Config, PROVIDER_CONFIGMAP, PROVIDER_FILE};
use crate::tests::fixtures::{Fixture, boot, is_free, namespace, run};
use crate::{CancellationToken, Coordinator};

#[compio::test]
async fn test_new_rejects_invalid_options() {
    let fixture = Fixture::new();
    let mut config = fixture.config();
    config.metadata.provider_name = "etcd".to_owned();
    let error = run(Coordinator::new(CancellationToken::new(), config)).await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("must be one of"), "{error}");
}

/// Each part that fails to start fails the start, which releases what it started before: its ports are free,
/// and the next start works.
#[compio::test]
async fn test_new_fails_to_start() {
    /// What a case sets in the configuration, with the address of another server.
    type Set = fn(&mut Config, String);
    fn invalid_tls() -> TlsOptions {
        TlsOptions {
            enabled: Some(true),
            trusted_ca_file: "/missing-ca.pem".to_owned(),
            ..TlsOptions::default()
        }
    }
    let cases: [(Set, &str); 12] = [
        (
            |config, _| config.server.internal.tls = invalid_tls(),
            "cert",
        ),
        (
            |config, taken| config.server.internal.bind_address = taken,
            "failed to start the internal gRPC server on 127.0.0.1:",
        ),
        (
            |config, _| config.observability.metric.tls = invalid_tls(),
            "cert",
        ),
        (
            |config, taken| config.observability.metric.bind_address = taken,
            "failed to start the metrics server on 127.0.0.1:",
        ),
        (
            |config, _| config.controller.tls = invalid_tls(),
            "No such file",
        ),
        (|config, _| config.server.public.tls = invalid_tls(), "cert"),
        (
            |config, taken| config.server.public.bind_address = taken,
            "failed to start the public gRPC server on 127.0.0.1:",
        ),
        // From here on, on the slot
        (
            |config, _| config.server.public.auth.provider = "ldap".to_owned(),
            "not implemented: authentication provider",
        ),
        (
            |config, _| config.server.internal.auth.enabled = Some(true),
            "not implemented: authentication provider",
        ),
        (
            |config, _| {
                config.metadata.provider_name = PROVIDER_FILE.to_owned();
                config.metadata.file.dir = "/dev/null/metadata".into();
            },
            "/dev/null/metadata",
        ),
        (
            |config, _| {
                config.metadata.provider_name = PROVIDER_CONFIGMAP.to_owned();
                config.metadata.kubernetes.namespace = "oxia".to_owned();
            },
            "no Kubernetes here",
        ),
        // Once the slot is ready
        (
            |config, _| config.observability.metric.bind_address = "192.0.2.1:0".to_owned(),
            "failed to start the metrics server on 192.0.2.1:",
        ),
    ];
    let fixture = Fixture::new();
    let mut valid = fixture.config();
    valid.observability.metric = MetricOptions {
        enabled: Some(true),
        bind_address: fixture.free_address(),
        ..MetricOptions::default()
    };
    let other = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let taken = other.local_addr().unwrap().to_string();
    for (set, reason) in cases {
        let mut failing = valid.clone();
        set(&mut failing, taken.clone());
        let failed = run(Coordinator::new(CancellationToken::new(), failing)).await;
        let error = failed.unwrap_err().to_string();
        assert!(error.contains(reason), "{reason}: {error}");
        for port in [&valid.server.public, &valid.server.internal] {
            assert!(is_free(&port.bind_address), "{reason}");
        }
    }
    let running = boot(valid, Coordinator::new).await;
    running.close().await.unwrap();
}

/// A host that has cancelled its context starts nothing.
#[compio::test]
async fn test_new_in_a_context_that_has_ended() {
    let fixture = Fixture::new();
    let ctx = CancellationToken::new();
    ctx.cancel();
    let coordinator = fixture.coordinator(ctx, fixture.config());
    run(coordinator).await.unwrap();
    // Nobody has led
    let status: ClusterStatus = fixture.stored().await;
    assert!(status.instance_id.is_empty());
}

/// A standby coordinator serves its metrics while it waits for the leadership, and reports whether it holds
/// it.
#[compio::test]
async fn test_new_serves_metrics_as_standby() {
    let fixture = Fixture::new();
    let holder = MemoryProvider::new(&fixture.store, "holder");
    holder.become_leader().await.unwrap();
    let mut config = fixture.config();
    let address = fixture.free_address();
    config.observability.metric = MetricOptions {
        enabled: Some(true),
        bind_address: address.clone(),
        ..MetricOptions::default()
    };
    let coordinator = boot(config, |ctx, config| fixture.coordinator(ctx, config)).await;

    wait_for_metric(&address, "oxia_coordinator_is_leader", 0).await;
    holder.close().await;
    wait_for_metric(&address, "oxia_coordinator_is_leader", 1).await;
    // Go's names, at zero before the first call
    let metrics = get_metrics(&address).unwrap();
    let started = r#"grpc_method="SplitShard",grpc_service="io.oxia.proto.v1.OxiaAdmin""#;
    assert!(metrics.contains(started), "{metrics}");
    fixture.store.revoke_leadership();
    coordinator.close().await.unwrap();
    assert!(is_free(&address));
}

/// Its files are there for the next coordinator. A configuration that can't be read keeps the first one from
/// leading, but not from serving, until someone repairs it.
#[compio::test]
async fn test_new_on_files() {
    let fixture = Fixture::new();
    let name = format!("oxia-coordinator-files-{}", std::process::id());
    let dir = Dir(std::env::temp_dir().join(name));
    std::fs::create_dir_all(&dir.0).unwrap();
    let path = dir.0.join("cluster.yaml");
    std::fs::write(&path, "namespaces: [").unwrap();
    let mut config = fixture.config();
    config.metadata.provider_name = PROVIDER_FILE.to_owned();
    config.metadata.file.dir.clone_from(&dir.0);

    let first = boot(config.clone(), Coordinator::new).await;
    let refusal = first.refusal().await.unwrap();
    assert_eq!(refusal.code(), Code::Unavailable);
    let servers = "servers: [{ public: 'a:1', internal: 'a:2' }]\n";
    std::fs::write(&path, servers).unwrap();
    first.wait_until_it_leads().await;
    // The lock on the file has one leader at a time
    let mut standby = config.clone();
    standby.server = fixture.config().server;
    let standby = boot(standby, Coordinator::new).await;
    assert!(standby.refusal().await.is_some());

    first.close().await.unwrap();
    standby.wait_until_it_leads().await;
    let status = std::fs::read_to_string(dir.0.join("cluster-status.json")).unwrap();
    assert!(status.contains("instanceId: "), "{status}");

    // Once the file is broken, the admins still see the last configuration, and change nothing on top of it
    std::fs::write(&path, "servers: [").unwrap();
    let request = CreateNamespaceRequest {
        namespace: Namespace {
            key_sorting: "natural".to_owned(),
            ..namespace("default", 1, 1)
        }
        .into(),
        ..Default::default()
    };
    let create = || standby.call::<CreateNamespaceResponse>("CreateNamespace", &request);
    let start = Instant::now();
    loop {
        let refused = create().await.unwrap_err();
        if refused.code() == Code::Internal {
            let expected = "the Configuration isn't valid";
            assert!(refused.message().contains(expected), "{refused}");
            break;
        }
        // The coordinator hasn't heard of the change yet, but nothing is stored over it
        assert_eq!(refused.code(), Code::Aborted, "{refused}");
        assert!(start.elapsed() < Duration::from_secs(30));
        oxia_rt::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(standby.refusal().await.map(|refusal| refusal.code()), None);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "servers: [");
    std::fs::write(&path, servers).unwrap();
    create().await.unwrap();
    standby.close().await.unwrap();
}

/// Waits until the metrics on `address` have `value` for the gauge `name`.
async fn wait_for_metric(address: &str, name: &str, value: i64) {
    let start = Instant::now();
    loop {
        let metrics = get_metrics(address).unwrap_or_default();
        let line = metrics.lines().find(|line| line.starts_with(name));
        if line.is_some_and(|line| line.ends_with(&format!(" {value}"))) {
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(30), "{line:?}");
        oxia_rt::sleep(Duration::from_millis(5)).await;
    }
}

fn get_metrics(address: &str) -> std::io::Result<String> {
    let mut stream = TcpStream::connect(address)?;
    stream.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    Ok(response)
}

/// A directory, removed after the test.
struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
