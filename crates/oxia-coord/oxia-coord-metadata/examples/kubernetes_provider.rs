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

//! A coordinator that does nothing but lead, in a pod of a real cluster: it waits until it leads, adds a
//! namespace to the configuration, and changes the status every second until another leads, and then
//! again, until SIGTERM. testdata/kubernetes/README.md says how to run it beside Go's.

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
    use std::rc::Rc;
    use std::time::Duration;

    use oxia_async::{CancellationToken, Tasks};
    use oxia_coord_metadata::error::MetadataError;
    use oxia_coord_metadata::{ApiServer, KubernetesConfig, KubernetesProvider, Metadata};
    use oxia_proto::io::oxia::proto::v1::Namespace;
    use oxia_rt::sleep;
    use oxia_signal::notify_context;
    use tracing::{info, warn};

    pub(super) async fn run() {
        tracing_subscriber::fmt().with_ansi(false).init();
        let mut arguments = std::env::args().skip(1);
        let (Some(name), Some(namespace)) = (arguments.next(), arguments.next()) else {
            panic!("the arguments are the name of the coordinator and the namespace of its pod");
        };
        let config = KubernetesConfig {
            namespace,
            status_name: "oxia-cluster-status".to_owned(),
            config_name: "oxia-cluster-config".to_owned(),
        };
        let ctx = CancellationToken::new();
        let server = ApiServer::from_pod().expect("this is a pod");
        let provider = KubernetesProvider::try_new(ctx.child_token(), server, &config, &name);
        let provider = provider.expect("the pod has the authorities of the API server");
        let metadata = Metadata::new(ctx.child_token(), provider, &name);

        let tasks = Tasks::new(ctx);
        let signalled = notify_context(&tasks).expect("the signals are caught");
        tasks.spawn(lead(Rc::clone(&metadata)));
        tasks.spawn(follow_config(tasks.ctx().clone(), Rc::clone(&metadata)));
        signalled.cancelled().await;
        info!("CLOSING");
        metadata.close().await;
        tasks.close().await;
        info!("CLOSED");
    }

    /// Leads again and again, until `metadata` closes.
    async fn lead(metadata: Rc<Metadata<KubernetesProvider>>) {
        loop {
            match metadata.become_leader().await {
                Ok(()) => info!("LEADS"),
                Err(MetadataError::Closed) => return,
                Err(error) => {
                    warn!(%error, "Can't lead yet");
                    sleep(Duration::from_secs(1)).await;
                    continue;
                }
            }
            if let Err(error) = describe(&metadata).await {
                warn!(%error, "Can't read the documents");
            }
            let namespace = Namespace {
                name: "from-rust".to_owned(),
                initial_shard_count: 2,
                replication_factor: 1,
                ..Namespace::default()
            };
            let created = metadata.create_namespace(namespace).await;
            info!(?created, "The namespace from-rust");
            loop {
                match metadata.allocate_shard_ids(1).await {
                    Ok(id) => info!(id, "CHANGED the status"),
                    Err(error) => {
                        warn!(%error, "A change failed");
                        if matches!(error, MetadataError::LeadershipLost | MetadataError::Closed) {
                            break;
                        }
                    }
                }
                sleep(Duration::from_secs(1)).await;
            }
            metadata.leadership_lost().await;
            info!(leader = metadata.leader(), "LOST");
        }
    }

    async fn describe(metadata: &Metadata<KubernetesProvider>) -> Result<(), MetadataError> {
        let (config, status) = (metadata.config().await?, metadata.status().await?);
        for namespace in &config.namespaces {
            info!(
                namespace = namespace.name,
                shards = namespace.initial_shard_count,
                "Configured"
            );
        }
        for (namespace, of_namespace) in &status.namespaces {
            for (shard, metadata) in &of_namespace.shards {
                let leader = metadata.leader.as_option().map(|server| &server.internal);
                info!(namespace, shard, term = metadata.term, status = ?metadata.status, leader, "Stored");
            }
        }
        info!(
            instance_id = status.instance_id,
            next_shard = status.shard_id_generator,
            "Stored"
        );
        Ok(())
    }

    async fn follow_config(ctx: CancellationToken, metadata: Rc<Metadata<KubernetesProvider>>) {
        let mut configs = metadata.watch_config();
        while let Some(config) = ctx.run_until_cancelled(configs.next()).await {
            let namespaces: Vec<_> = config.namespaces.iter().map(|of| &of.name).collect();
            info!(
                ?namespaces,
                leader = metadata.leader(),
                "The configuration changed"
            );
        }
    }
}
