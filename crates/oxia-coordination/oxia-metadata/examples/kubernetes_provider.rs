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

//! A coordinator that does nothing but lead, in a pod of a real cluster: it takes the Lease, reads both
//! documents, adds a namespace to the configuration, and stores the status every second, until another
//! leads, and then again, until SIGTERM. testdata/kubernetes/README.md says how to run it beside Go's.

/// A simulation has no provider on Kubernetes.
#[cfg(compio_sim)]
fn main() {}

#[cfg(not(compio_sim))]
#[compio::main]
async fn main() {
    kubernetes::run().await;
}

#[cfg(not(compio_sim))]
mod kubernetes {
    use std::convert::Infallible;
    use std::rc::Rc;
    use std::time::Duration;

    use oxia_async::{CancellationToken, Tasks};
    use oxia_metadata::error::MetadataError;
    use oxia_metadata::{
        ApiServer, KubernetesConfig, KubernetesProvider, MetadataProvider, Version, Versioned,
    };
    use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, ClusterStatus, Namespace};
    use oxia_rt::sleep;
    use oxia_signal::notify_context;
    use tokio::select;
    use tracing::{info, warn};

    /// The namespace that the example adds to the configuration.
    const ADDED: &str = "from-rust";

    pub(super) async fn run() {
        tracing_subscriber::fmt().with_ansi(false).init();
        let mut arguments = std::env::args().skip(1);
        let (Some(name), Some(namespace)) = (arguments.next(), arguments.next()) else {
            panic!("the arguments are the name of the coordinator and the namespace of its pod");
        };
        let tasks = Tasks::new(CancellationToken::new());
        let ctx = notify_context(&tasks).expect("the signals are caught");
        let config = KubernetesConfig {
            namespace,
            status_name: "oxia-cluster-status".to_owned(),
            config_name: "oxia-cluster-config".to_owned(),
        };
        let server = ApiServer::from_pod().expect("this is a pod");
        let provider =
            KubernetesProvider::try_new(CancellationToken::new(), server, &config, &name)
                .expect("the authorities of the API server are in the pod");
        let provider = Rc::new(provider);
        let watched = Rc::clone(&provider);
        let closed = ctx.clone();
        tasks.spawn(async move {
            while closed
                .run_until_cancelled(watched.config_changed())
                .await
                .is_some()
            {
                info!(
                    leader = watched.leader(),
                    "The configuration may have changed"
                );
            }
        });

        let mut last: Option<Versioned<ClusterStatus>> = None;
        while !ctx.is_cancelled() {
            info!(leader = provider.leader(), "Waiting for the leadership");
            select! {
                () = ctx.cancelled() => break,
                leads = provider.become_leader() => leads.expect("the coordinator has a name"),
            }
            info!("LEADS");
            if let Some(last) = &last {
                let stored = provider.store(&last.document, &last.version).await;
                info!(?stored, "A store as of the last leadership");
            }
            select! {
                () = ctx.cancelled() => {}
                () = provider.leadership_lost() => info!("LOST"),
                Err(error) = change(&provider, &mut last) => {
                    warn!(%error, "Starting over");
                    sleep(Duration::from_secs(1)).await;
                }
            }
        }
        provider.close().await;
        info!("CLOSED");
        tasks.close().await;
    }

    /// Reads both documents, then changes the status every second, until it fails.
    async fn change(
        provider: &KubernetesProvider,
        last: &mut Option<Versioned<ClusterStatus>>,
    ) -> Result<Infallible, MetadataError> {
        let mut configuration: Versioned<ClusterConfiguration> = provider.load().await?;
        let mut namespaces = configuration.document.namespaces.iter();
        info!(
            version = ?configuration.version,
            namespaces = ?namespaces.clone().map(|namespace| &namespace.name).collect::<Vec<_>>(),
            servers = configuration.document.servers.len(),
            "The configuration"
        );
        if configuration.version != Version::Missing
            && !namespaces.any(|namespace| namespace.name == ADDED)
        {
            configuration.document.namespaces.push(Namespace {
                name: ADDED.to_owned(),
                initial_shard_count: 2,
                replication_factor: 1,
                ..Namespace::default()
            });
            let version = provider
                .store(&configuration.document, &configuration.version)
                .await?;
            info!(?version, "Added a namespace to the configuration");
        }
        let mut status: Versioned<ClusterStatus> = provider.load().await?;
        for (namespace, of_namespace) in &status.document.namespaces {
            for (shard, metadata) in &of_namespace.shards {
                info!(namespace, shard, ?metadata, "The status");
            }
        }
        info!(version = ?status.version, instance_id = status.document.instance_id, "The status");
        let mut stores = 0;
        loop {
            // The next server to place a shard on: any is right
            status.document.server_idx = status.document.server_idx.wrapping_add(1);
            *last = Some(status.clone());
            status.version = provider.store(&status.document, &status.version).await?;
            stores += 1;
            if stores % 10 == 1 {
                info!(stores, version = ?status.version, "Stored the status");
            }
            sleep(Duration::from_secs(1)).await;
        }
    }
}
