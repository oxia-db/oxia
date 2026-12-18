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

use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use http::HeaderMap;
use oxia_common::constant::DEFAULT_NAMESPACE;
use oxia_proto::google::rpc::ErrorInfo;
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments,
};

use super::*;
use crate::controller::shards_director::tests::simulate;
use crate::router::inbox::inbox;
use crate::router::method::{Port, find};
use crate::router::shards::Shard;
use crate::router::stream::{CoreId, Open, Streams, ToCaller};

#[test]
fn test_leader_hint_without_client() {
    simulate(async |env| {
        let namespace = NamespaceShardsAssignment {
            assignments: vec![ShardAssignment {
                shard: 2,
                leader: b"leader:6648".to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let assignments = ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        env.assignments.update(Arc::new(assignments.into()));
        let followed = env.shard(2);
        followed
            .get_or_create_follower(DEFAULT_NAMESPACE, 1, None)
            .await
            .unwrap();

        let (sender, _inbox) = inbox();
        let streams = Streams::new(CoreId(0), vec![sender]);
        let head = Open {
            method: find(Port::Public, "/io.oxia.proto.v1.OxiaClient/Read").unwrap(),
            shard: 2,
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        let (caller, end) = streams.open_here(head, Some(Bytes::from_static(b"\x08\x02")));
        Rc::clone(&followed).open(end);

        let ToCaller::Close(status) = caller.next().await else {
            panic!("the call got a response")
        };
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        let info = ErrorInfo::decode_from_slice(&status.details()[0].value).unwrap();
        let hint: HashMap<_, _> = info.metadata.into_iter().collect();
        let expected = [("shard", "2"), ("leader", "leader:6648")]
            .map(|(key, value)| (key.to_owned(), value.to_owned()));
        assert_eq!(hint, HashMap::from(expected));
        Shard::close(followed).await;
    });
}
