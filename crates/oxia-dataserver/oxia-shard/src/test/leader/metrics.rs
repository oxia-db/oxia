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

//! The tests of the metrics.

use crate::Shard;
use oxia_db::kvstore::tests::kv_metric;

use super::fixtures::simulate;
use super::requests::{become_leader, new_term, write};

#[test]
fn test_leader_controller_reports_offset_gauges_while_leading() {
    simulate(async |env| {
        let namespace = "leader-offset-gauges";
        let lc = env.open_in(namespace).await;
        let gauges = || {
            (
                kv_metric("oxia_server_leader_head_offset", namespace),
                kv_metric("oxia_server_leader_commit_offset", namespace),
            )
        };
        let log = lc.log().await;
        let wal_last_offset = || Some(log.last_offset() as f64);

        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();
        assert_eq!(gauges(), (wal_last_offset(), wal_last_offset()));

        new_term(&lc, 2).await.unwrap();
        assert_eq!(gauges(), (None, None));

        new_term(&lc, 3).await.unwrap();
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        assert_eq!(gauges(), (wal_last_offset(), wal_last_offset()));

        lc.close().await.unwrap();
        assert_eq!(gauges(), (None, None));
    });
}
