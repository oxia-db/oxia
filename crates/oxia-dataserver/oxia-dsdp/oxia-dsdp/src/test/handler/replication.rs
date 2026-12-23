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

use http::HeaderMap;
use oxia_dsapi::headers::{
    METADATA_NAMESPACE, METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
};
use oxia_stream::inbox::inbox;
use oxia_stream::method::{Port, find};
use oxia_stream::stream::{CallerEnd, CoreId, Letter, Open, ShardEnd, Streams};

use super::*;
use crate::controller::shards_director::tests::{Sd, simulate};

const NAMESPACE: &str = "default";
const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";

#[test]
fn test_set_split_hash_range() {
    simulate(async |env| {
        let director = env.shard(1);
        let follower = director
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        let headers = [
            (METADATA_SPLIT_HASH_RANGE_MIN, "100"),
            (METADATA_SPLIT_HASH_RANGE_MAX, "200"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "0"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "300"),
        ];
        let (_caller, end) = open(&director, &headers);
        set_split_hash_range(&follower, &end, 2).await.unwrap();
        let (range, parent) = follower.split_hash_ranges();
        assert_eq!(range.map(|r| (r.min, r.max)), Some((100, 200)));
        assert_eq!(parent.map(|r| (r.min, r.max)), Some((0, 300)));

        let other = env.shard(2);
        let follower = other
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        let (_caller, end) = open(&other, &[]);
        set_split_hash_range(&follower, &end, 2).await.unwrap();
        assert_eq!(follower.split_hash_ranges(), (None, None));
        for director in [director, other] {
            director.follower().unwrap().close().await.unwrap();
        }
    });
}

/// Opens a stream of `Replicate` to the shard of `director`, of term 1 in the
/// default namespace, with `headers` too.
fn open(director: &Sd, headers: &[(&'static str, &str)]) -> (CallerEnd, ShardEnd) {
    let (sender, _inbox) = inbox::<Letter>();
    let streams = Streams::new(CoreId(0), vec![sender]);
    let mut metadata = HeaderMap::new();
    metadata.insert(METADATA_NAMESPACE, NAMESPACE.parse().unwrap());
    for (key, value) in headers {
        metadata.append(*key, value.parse().unwrap());
    }
    let head = Open {
        method: find(Port::Internal, REPLICATE).unwrap(),
        shard: director.shard(),
        term: Some(1),
        metadata,
        deadline: None,
    };
    streams.open_here(head, None)
}
