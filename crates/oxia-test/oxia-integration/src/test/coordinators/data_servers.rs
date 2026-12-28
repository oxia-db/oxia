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
use std::time::Duration;

use oxia_coord_ctl::rpc::{AssignmentsStream, HealthWatch};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_proto::replication::ServingStatus as Role;

use super::*;
use crate::coordinators::Hold;
use crate::{Cluster, join};

const INSTANCE: &str = "simulation";

const SHARD: i64 = 7;

const LIMIT: Duration = Duration::from_secs(60);

/// A cluster of `servers` data servers that run, and the name and the addresses of each.
async fn start(servers: usize) -> (Cluster, Vec<DataServerIdentity>) {
    let cluster = Cluster::new(servers, NonZeroUsize::MIN);
    cluster.start_all().await.unwrap();
    let identities = (0..servers).map(|i| DataServerIdentity {
        name: Some(cluster.machine(i).name()),
        public: cluster.public_address(i),
        internal: cluster.internal_address(i),
        ..DataServerIdentity::default()
    });
    let identities = identities.collect();
    (cluster, identities)
}

fn calls_of(coordinator: usize, record: &Arc<Record>) -> RecordedCalls {
    let calls = GrpcCoordinationProvider::new(None, INSTANCE.to_owned());
    RecordedCalls::new(coordinator, Arc::clone(record), calls)
}

async fn bind(calls: &impl CoordinationProvider, server: &DataServerIdentity) {
    let request = HandshakeRequest {
        instance_id: INSTANCE.into(),
        ..HandshakeRequest::default()
    };
    calls.handshake(server, &request).await.unwrap();
}

async fn fence(
    calls: &impl CoordinationProvider,
    server: &DataServerIdentity,
    term: i64,
) -> Result<NewTermResponse, CtlError> {
    let request = NewTermRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        shard: SHARD,
        term,
        ..NewTermRequest::default()
    };
    calls.new_term(server, &request).await
}

async fn status_of(
    calls: &impl CoordinationProvider,
    server: &DataServerIdentity,
) -> Result<GetStatusResponse, CtlError> {
    let request = GetStatusRequest {
        shard: SHARD,
        ..GetStatusRequest::default()
    };
    calls.get_status(server, &request).await
}

/// The calls of a shard, from its first term to its deletion: those that change it are recorded, in their order, and the
/// other ones aren't.
#[test]
fn test_calls_that_change_a_shard_are_recorded() {
    crate::test("test_calls_that_change_a_shard_are_recorded", || async {
        let (_cluster, servers) = start(2).await;
        let [leader, follower] = &servers[..] else {
            unreachable!("there are two of them")
        };
        let record = Record::new(1);
        let calls = calls_of(0, &record);
        let mut heads = Vec::new();
        for server in &servers {
            bind(&calls, server).await;
            let health = calls.check_health(server).await.unwrap();
            assert_eq!(health, ServingStatus::SERVING);
            heads.push(fence(&calls, server, 1).await.unwrap().head_entry_id);
        }
        let watch = calls.watch_health(leader).await.unwrap();
        assert_eq!(watch.next_status().await.unwrap(), ServingStatus::SERVING);

        let (shard, term) = (SHARD, 1);
        let request = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard,
            term,
            replication_factor: 2,
            ..BecomeLeaderRequest::default()
        };
        calls.become_leader(leader, &request).await.unwrap();
        let request = AddFollowerRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard,
            term,
            follower_name: follower.internal.clone().into(),
            follower_head_entry_id: heads[1].clone(),
            ..AddFollowerRequest::default()
        };
        calls.add_follower(leader, &request).await.unwrap();
        let status = status_of(&calls, leader).await.unwrap();
        assert_eq!(status.status, Role::LEADER);
        let request = FreezeShardRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard,
            term,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        calls.freeze_shard(leader, &request).await.unwrap();
        let request = RemoveObserverRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard,
            term,
            ..RemoveObserverRequest::default()
        };
        calls.remove_observer(leader, &request).await.unwrap();
        for server in &servers {
            let request = DeleteShardRequest {
                namespace: DEFAULT_NAMESPACE.into(),
                shard,
                term,
                ..DeleteShardRequest::default()
            };
            calls.delete_shard(server, &request).await.unwrap();
        }

        let recorded = record.lock().calls.clone();
        assert!(
            recorded.iter().all(|call| {
                (call.coordinator, call.leadership) == (0, 1) && (call.shard, call.term) == (7, 1)
            }),
            "{recorded:?}"
        );
        let recorded: Vec<_> = recorded
            .iter()
            .map(|call| (call.method, call.data_server.as_str()))
            .collect();
        let expected = [
            (Method::NewTerm, "server-0"),
            (Method::NewTerm, "server-1"),
            (Method::BecomeLeader, "server-0"),
            (Method::AddFollower, "server-0"),
            (Method::FreezeShard, "server-0"),
            (Method::RemoveObserver, "server-0"),
            (Method::DeleteShard, "server-0"),
            (Method::DeleteShard, "server-1"),
        ];
        assert_eq!(recorded, expected);

        let stream = calls.push_shard_assignments(leader).await.unwrap();
        stream.send(&ShardAssignments::default()).await.unwrap();
        calls.close();
        assert!(matches!(stream.ended().await, CtlError::CallCancelled));
    });
}

/// A call is held before it is made, and again once the data server has done what it asks for. One that is refused has
/// no answer to be held at.
#[test]
fn test_call_is_held_before_it_is_made_and_before_its_answer() {
    crate::test(
        "test_call_is_held_before_it_is_made_and_before_its_answer",
        || async {
            let (_cluster, servers) = start(1).await;
            let server = &servers[0];
            let record = Record::new(1);
            let calls = calls_of(0, &record);
            bind(&calls, server).await;
            let made = Hold::new(&record, 0, |step| matches!(step, Step::Call(_)));
            let answered = Hold::new(&record, 0, |step| matches!(step, Step::Answered(_)));
            let look = async {
                // Its calls aren't recorded
                let calls = GrpcCoordinationProvider::new(None, INSTANCE.to_owned());
                made.reached(LIMIT).await.unwrap();
                status_of(&calls, server).await.unwrap_err();
                drop(made);
                answered.reached(LIMIT).await.unwrap();
                assert_eq!(status_of(&calls, server).await.unwrap().term, 2);
                drop(answered);
            };
            let (fenced, ()) = join(fence(&calls, server, 2), look).await;
            fenced.unwrap();

            let answered = Hold::new(&record, 0, |step| matches!(step, Step::Answered(_)));
            fence(&calls, server, 1).await.unwrap_err();
            answered.reached(LIMIT).await.unwrap_err();
            assert_eq!(record.lock().calls.len(), 2);
            assert_eq!(calls_of(0, &record).leadership, 2);
        },
    );
}
