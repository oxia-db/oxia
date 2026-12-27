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

//! The tests of the records of the checksums, which Go has none of.

use buffa::Message;
use oxia_db::tests::{commit_offset, stored_checksum};
use oxia_proto::proto::__buffa::oneof::{control_request, log_entry_value};
use oxia_proto::proto::LogEntryValue;

use super::*;
use crate::state::leader::tests::{
    Env, Lc, become_leader, capture_logs, entries, freeze, new_term, new_term_with_features,
    simulate, write,
};
use crate::{Shard, ShardControl};

const INTERVAL: Duration = Duration::from_millis(20);

/// Each tick has the leaders whose database has `FEATURE_DB_CHECKSUM` record its checksum, and
/// no other.
#[compio::test]
async fn test_leader_records_its_checksum_every_interval_with_the_feature() {
    simulate(async |env| {
        let env = env.with_checksum_interval(INTERVAL);
        let with = lead(&env, "with", &[Feature::FEATURE_DB_CHECKSUM]).await;
        let without = lead(&env, "without", &[]).await;
        let (with_head, without_head) = (head(&with).await, head(&without).await);

        let mut ticks = 0;
        while head(&with).await < with_head + 2 {
            assert!(ticks < 1000, "no record of the checksum");
            oxia_rt::sleep(INTERVAL).await;
            ticks += 1;
        }
        assert_eq!(head(&without).await, without_head);
        for lc in [with, without] {
            lc.close().await.unwrap();
        }
    })
    .await;
}

/// A leader that has no interval records nothing.
#[compio::test]
async fn test_leader_records_no_checksum_without_an_interval() {
    simulate(async |env| {
        let lc = lead(&env, "never", &[Feature::FEATURE_DB_CHECKSUM]).await;
        let start = head(&lc).await;
        oxia_rt::sleep(INTERVAL * 5).await;
        assert_eq!(head(&lc).await, start);
        lc.close().await.unwrap();
    })
    .await;
}

/// A tick that the leader misses is dropped, as Go's ticker drops it: the next comes an
/// interval after the late one.
#[compio::test]
async fn test_leader_drops_the_records_of_its_checksum_that_it_misses() {
    simulate(async |env| {
        let interval = Duration::from_millis(200);
        let env = env.with_checksum_interval(interval);
        let lc = lead(&env, "late", &[Feature::FEATURE_DB_CHECKSUM]).await;
        let start = head(&lc).await;
        oxia_rt::sleep(interval / 4).await;

        std::thread::sleep(interval * 5 / 2);
        oxia_rt::sleep(interval / 4).await;
        assert_eq!(head(&lc).await, start + 1);
        lc.close().await.unwrap();
    })
    .await;
}

/// The records end with the term, which waits for the one that is under way.
#[compio::test]
async fn test_leader_records_its_checksum_until_the_term_ends() {
    simulate(async |env| {
        let env = env.with_checksum_interval(INTERVAL);
        let lc = lead(&env, "ends", &[Feature::FEATURE_DB_CHECKSUM]).await;
        let start = head(&lc).await;
        env.eventually(async || lc.applied_offset().await > start)
            .await;

        let fenced = oxia_rt::timeout(Duration::from_secs(10), new_term(&lc, 2)).await;
        let fenced = fenced.expect("the records didn't end").unwrap();
        oxia_rt::sleep(INTERVAL * 5).await;
        assert_eq!(head(&lc).await, fenced.head_entry_id.offset);

        // Those of the next term go on
        become_leader(&lc, 2, 1, &[Feature::FEATURE_DB_CHECKSUM])
            .await
            .unwrap();
        let start = head(&lc).await;
        env.eventually(async || lc.applied_offset().await > start)
            .await;
        let closed = oxia_rt::timeout(Duration::from_secs(10), lc.close()).await;
        closed.expect("the records didn't end").unwrap();
    })
    .await;
}

/// A record is an entry of the log. Its apply returns the checksum of the database, which it
/// doesn't change.
#[compio::test]
async fn test_leader_controller_propose_record_checksum() {
    simulate(async |env| {
        let lc = env.open().await;
        let checksum = [Feature::FEATURE_DB_CHECKSUM];
        new_term_with_features(&lc, 1, &checksum).await;
        become_leader(&lc, 1, 1, &checksum).await.unwrap();
        write(&lc, "a").await.unwrap();
        let db = lc.db().await.unwrap();
        let before = stored_checksum(&db).await;
        assert!(!before.is_zero());

        let quorum = lc.quorum().await;
        record(&quorum).await;
        let entries = entries(&lc).await;
        let last = entries.last().unwrap();
        let value = LogEntryValue::decode_from_slice(&last.value).unwrap();
        let Some(log_entry_value::Value::ControlRequest(request)) = value.value else {
            panic!("{value:?}");
        };
        assert!(matches!(
            request.value,
            Some(control_request::Value::RecordChecksum(_))
        ));
        assert_eq!(commit_offset(&db).await, last.offset);
        assert_eq!(stored_checksum(&db).await, before);
        drop(db);
        lc.close().await.unwrap();
    })
    .await;
}

/// A record that the leader refuses, here while it is frozen and once its term has ended, is logged.
#[compio::test]
async fn test_leader_controller_propose_record_checksum_logs_a_failure() {
    let logs = capture_logs(async {
        simulate(async |env| {
            let checksum = [Feature::FEATURE_DB_CHECKSUM];
            let lc = lead(&env, "refused", &checksum).await;
            write(&lc, "a").await.unwrap();
            freeze(&lc, 1, true).await.unwrap();
            let quorum = lc.quorum().await;
            record(&quorum).await;
            lc.close().await.unwrap();
            record(&quorum).await;
        })
        .await;
    })
    .await;
    let failed: Vec<_> = logs
        .iter()
        .filter(|line| line.contains("Failed to record checksum"))
        .collect();
    let expected = "WARN oxia_shard::state::leader::checksums: Failed to record checksum shard=1 \
                    term=1 error=oxia: node is not leader";
    assert_eq!(failed, [expected; 2], "{logs:#?}");
}

/// The leader of term 1 of the shard of `namespace`, whose database has `features`.
async fn lead(env: &Env, namespace: &str, features: &[Feature]) -> Rc<Lc> {
    let lc = env.open_in(namespace).await;
    new_term_with_features(&lc, 1, features).await;
    become_leader(&lc, 1, 1, features).await.unwrap();
    lc
}

async fn head(lc: &Lc) -> i64 {
    lc.get_status().await.unwrap().head_offset
}
