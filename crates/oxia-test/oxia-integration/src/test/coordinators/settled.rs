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

use std::num::NonZeroUsize;

use buffa::MessageField;
use compio_sim::net;
use oxia_proto::io::oxia::proto::v1::{DataServerStatus, EnsembleChangeMetadata, NamespaceStatus};

use super::*;
use crate::coordinators::namespace;
use crate::{Cluster, wait_caught_up};

const LIMIT: Duration = Duration::from_secs(60);

/// As long as the cluster has to get to rest, where it doesn't.
const NEVER: Duration = Duration::from_secs(1);

/// The coordinators of `cluster`, of which there is none: a test writes the status itself. The namespace has a shard of
/// so many `replicas`.
async fn no_coordinators(cluster: &Cluster, replicas: u32) -> Coordinators<'_> {
    let coordinators = Coordinators::new(cluster, 0).await;
    let namespace = namespace(DEFAULT_NAMESPACE, 1, replicas);
    coordinators
        .configure(|config| config.namespaces.push(namespace))
        .await;
    coordinators
}

/// The shard 0 at rest, led by `leader`, which is one of its `members`, in `term`.
fn shard(leader: &DataServerIdentity, members: &[DataServerIdentity], term: i64) -> ShardMetadata {
    ShardMetadata {
        status: ShardStatus::SteadyState.into(),
        term,
        leader: MessageField::some(leader.clone()),
        ensemble: members.to_vec(),
        ensemble_caught_up: true,
        ..ShardMetadata::default()
    }
}

/// A status with `shard` alone. Its instance is the one of a [`Coordinator`].
fn status(shard: Option<ShardMetadata>) -> ClusterStatus {
    let namespace = NamespaceStatus {
        shards: shard.into_iter().map(|shard| (0, shard)).collect(),
        ..NamespaceStatus::default()
    };
    ClusterStatus {
        instance_id: "simulation".to_owned(),
        namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
            .into_iter()
            .collect(),
        ..ClusterStatus::default()
    }
}

/// What isn't done by the documents is told, without a question to the data servers.
#[test]
fn test_cluster_is_not_at_rest_while_the_documents_say_so() {
    crate::test(
        "test_cluster_is_not_at_rest_while_the_documents_say_so",
        || async {
            let cluster = Cluster::new(4, NonZeroUsize::MIN);
            let coordinators = no_coordinators(&cluster, 2).await;
            let servers: Vec<_> = (0..4).map(|i| coordinators.data_server(i)).collect();
            // The last one left, and still runs
            cluster.start(3).await.unwrap();
            coordinators
                .configure(|config| config.servers.truncate(3))
                .await;

            let at_rest = shard(&servers[0], &servers[..2], 1);
            let but = |change: fn(&mut ShardMetadata, &[DataServerIdentity])| {
                let mut shard = at_rest.clone();
                change(&mut shard, &servers);
                status(Some(shard))
            };
            let mut other_namespace = status(Some(at_rest.clone()));
            let other = NamespaceStatus::default();
            other_namespace.namespaces.insert("other".to_owned(), other);
            let mut draining = status(Some(at_rest.clone()));
            let state = DataServerStatus {
                state: DataServerState::DATA_SERVER_STATE_DRAINING.into(),
                ..DataServerStatus::default()
            };
            draining.data_servers.insert("server-3".to_owned(), state);
            for (status, failure) in [
                (ClusterStatus::default(), "namespace default isn't created"),
                (status(None), "namespace default has 0 shards"),
                (other_namespace, "namespace other isn't deleted"),
                (draining, "server-3 left, and is DATA_SERVER_STATE_DRAINING"),
                (
                    but(|shard, _| shard.status = ShardStatus::Election.into()),
                    "shard 0: it is Election in term 1",
                ),
                (
                    but(|shard, servers| shard.ensemble.push(servers[2].clone())),
                    "shard 0: it has 3 replicas, not 2",
                ),
                (
                    but(|shard, _| shard.ensemble_caught_up = false),
                    "shard 0: its replicas haven't caught up",
                ),
                (
                    but(|shard, _| {
                        shard.ensemble_change = EnsembleChangeMetadata::default().into();
                    }),
                    "shard 0: its replicas haven't caught up",
                ),
                (
                    but(|shard, servers| shard.ensemble[1] = servers[3].clone()),
                    "shard 0: it has a replica on server-3, which left",
                ),
                (
                    but(|shard, servers| {
                        shard.pending_delete_shard_nodes = servers[2..].to_vec();
                    }),
                    "shard 0: its copy on server-3 isn't deleted",
                ),
            ] {
                coordinators.change_status(|stored| *stored = status).await;
                assert_eq!(coordinators.unsettled().await, [failure]);
            }
        },
    );
}

/// Each member has to be in its role, in the term of the status, with every entry of the leader. A cluster that isn't
/// at rest is checked no further: the elections of the last check would hide what went wrong.
#[test]
fn test_cluster_is_at_rest_once_the_data_servers_agree() {
    crate::test(
        "test_cluster_is_at_rest_once_the_data_servers_agree",
        || async {
            let cluster = Cluster::new(2, NonZeroUsize::MIN);
            cluster.start_all().await.unwrap();
            let elections = Coordinator::new(&cluster);
            let leader = elections.elect_and_add_followers().await;
            let client = Client::new(&cluster);
            client.write(leader, "k", b"v").await.unwrap();
            wait_caught_up(&cluster, &elections, LIMIT).await.unwrap();

            let coordinators = no_coordinators(&cluster, 2).await;
            let servers = [0, 1].map(|i| coordinators.data_server(i));
            let in_term = |term| status(Some(shard(&servers[leader], &servers, term)));
            let steady = coordinators.wait_status(LIMIT, "a leader", is_steady);
            let store = coordinators.change_status(|stored| *stored = in_term(1));
            assert_eq!(crate::join(steady, store).await.0, Ok(()));
            assert_eq!(coordinators.wait_settled(LIMIT).await, Ok(()));

            coordinators
                .change_status(|stored| *stored = in_term(2))
                .await;
            let failures = coordinators.wait_settled(NEVER).await.unwrap_err();
            assert_eq!(failures.len(), 3, "{failures:?}");
            let head = elections.status(leader).await.unwrap().head_offset;
            let expected = format!(
                "shard 0: server-{leader} is LEADER in term 1, with the entries up to {head}, \
                 committed up to {head}: server-{leader} leads term 2, up to Some({head})"
            );
            assert!(failures.contains(&expected), "{failures:?}");
            assert_eq!(failures[2], "the cluster isn't at rest after 1s");

            cluster.kill(1 - leader);
            coordinators
                .change_status(|stored| *stored = in_term(1))
                .await;
            let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, 1);
            let failures = coordinators.verify(&workload, NEVER).await;
            let gone = format!("shard 0: server-{} answers ", 1 - leader);
            assert!(failures[0].starts_with(&gone), "{failures:?}");
            assert_eq!(elections.status(leader).await.unwrap().term, 1);

            let failures = coordinators.check_replicas(NEVER).await;
            let gone = format!("shard 0: server {} doesn't get to lead", 1 - leader);
            assert!(
                failures.iter().any(|f| f.starts_with(&gone)),
                "{failures:?}"
            );
            // One without a replica everywhere is left out
            let alone = shard(&servers[leader], &servers[leader..=leader], 1);
            coordinators
                .change_status(|stored| *stored = status(Some(alone)))
                .await;
            let failures = coordinators.check_replicas(NEVER).await;
            assert_eq!(failures, Vec::<String>::new());
            let never = coordinators.wait_status(NEVER, "no shard", |s| s.namespaces.is_empty());
            assert_eq!(never.await, Err("no shard: not within 1s".to_owned()));
        },
    );
}

/// A majority has the last entry, and one member doesn't: the shard takes writes, and isn't at rest until that one has
/// it.
#[test]
fn test_cluster_is_not_at_rest_while_a_member_is_behind() {
    crate::test(
        "test_cluster_is_not_at_rest_while_a_member_is_behind",
        || async {
            let cluster = Cluster::new(3, NonZeroUsize::MIN);
            cluster.start_all().await.unwrap();
            let elections = Coordinator::new(&cluster);
            let leader = elections.elect_and_add_followers().await;
            wait_caught_up(&cluster, &elections, LIMIT).await.unwrap();
            let behind = (leader + 1) % cluster.len();
            net::partition(cluster.machine(leader), cluster.machine(behind));
            let client = Client::new(&cluster);
            client.write(leader, "k", b"v").await.unwrap();
            let head = elections.status(leader).await.unwrap().head_offset;

            let coordinators = no_coordinators(&cluster, 3).await;
            let servers = [0, 1, 2].map(|i| coordinators.data_server(i));
            let stored_status = status(Some(shard(&servers[leader], &servers, 1)));
            coordinators
                .change_status(|stored| *stored = stored_status)
                .await;
            let failures = coordinators.wait_settled(NEVER).await.unwrap_err();
            assert_eq!(failures.len(), 2, "{failures:?}");
            let expected = format!(
                "shard 0: server-{behind} is FOLLOWER in term 1, with the entries up to {}, ",
                head - 1
            );
            assert!(failures[0].starts_with(&expected), "{failures:?}");
            net::heal_all();
            assert_eq!(coordinators.wait_settled(LIMIT).await, Ok(()));
        },
    );
}
