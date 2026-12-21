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

use oxia_proto::io::oxia::proto::v1::{KeyComparisonType, SecondaryIndex};
use oxia_proto::replication::{KeySortingType, NewTermOptions};

use super::*;
use crate::Coordinator;

#[test]
fn test_client_reads_lists_and_scans_with_the_options_of_the_term() {
    crate::test(|_| async {
        let mut cluster = Cluster::new(1, NonZeroUsize::new(1).unwrap());
        cluster.configure(|options| options.storage.database.read_cache_size_mb = 1);
        cluster.start(0).await.unwrap();
        let mut coordinator = Coordinator::new(&cluster);
        coordinator.set_new_term_options(NewTermOptions {
            key_sorting: KeySortingType::NATURAL.into(),
            ..NewTermOptions::default()
        });
        let leader = coordinator.elect().await.unwrap();
        let client = Client::new(&cluster);
        for key in ["aa", "a/b"] {
            let put = PutRequest {
                key: key.into(),
                value: key.as_bytes().to_vec(),
                secondary_indexes: vec![SecondaryIndex {
                    index_name: b"idx".to_vec(),
                    secondary_key: format!("s-{key}").into_bytes(),
                    ..SecondaryIndex::default()
                }],
                ..PutRequest::default()
            };
            assert_eq!(
                client.write_put(leader, put).await.unwrap().status,
                KvStatus::OK
            );
        }

        // Natural sorting puts "a/b" first, as '/' sorts before 'a';
        // hierarchical sorting would put "aa" first, as it has fewer levels
        let all = ListRequest::default();
        assert_eq!(
            client.list(leader, all).await.unwrap(),
            [b"a/b".to_vec(), b"aa".to_vec()]
        );
        let scan = RangeScanRequest::default();
        let records = client.range_scan(leader, scan).await.unwrap();
        let keys: Vec<_> = records.iter().map(|record| record.key.clone()).collect();
        assert_eq!(keys, [Some(b"a/b".to_vec()), Some(b"aa".to_vec())]);
        assert_eq!(records[1].value.as_deref(), Some(&b"aa"[..]));

        let higher = GetRequest {
            key: "a/b".into(),
            include_value: true,
            comparison_type: KeyComparisonType::HIGHER.into(),
            ..GetRequest::default()
        };
        let found = client.get_with(leader, higher).await.unwrap().unwrap();
        assert_eq!(found.key.as_deref(), Some(&b"aa"[..]));
        let by_index = GetRequest {
            key: "s-aa".into(),
            include_value: true,
            secondary_index_name: Some(b"idx".to_vec()),
            ..GetRequest::default()
        };
        let found = client.get_with(leader, by_index).await.unwrap().unwrap();
        assert_eq!(found.key.as_deref(), Some(&b"aa"[..]));
        let by_index = ListRequest {
            start_inclusive: b"s-".to_vec(),
            end_exclusive: b"s-z".to_vec(),
            secondary_index_name: Some(b"idx".to_vec()),
            ..ListRequest::default()
        };
        assert_eq!(
            client.list(leader, by_index).await.unwrap(),
            [b"a/b".to_vec(), b"aa".to_vec()]
        );
    });
}
