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

use crate::controller::statemachine::tests::control_entry;
use crate::db::kvstore::tests::{kv_metric, metric};

use super::fixtures::{NoProvider, SHARD, simulate};
use super::requests::{
    add_observer, become_leader, become_leader_request, become_leader_with, feature_enable_values,
    new_term, remove_observer, write,
};
use crate::db::INVALID_TERM;
use crate::wal::INVALID_OFFSET;
use oxia_proto::replication::Feature;

#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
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
        let wal_last_offset = || Some(lc.wal.last_offset() as f64);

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

#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_leader_controller_reports_the_observer_ack_offset_gauge() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        add_observer(&lc, 1, "ack-gauge-observer", invalid, Some(7))
            .await
            .unwrap();
        let labels = ["follower=\"ack-gauge-observer:7\"", "shard=\"1\""];
        let ack_offset = metric("oxia_server_observer_ack_offset_count", &labels);
        assert_eq!(ack_offset, Some(INVALID_OFFSET as f64));

        remove_observer(&lc, 1, "ack-gauge-observer", 7)
            .await
            .unwrap();
        assert_eq!(
            metric("oxia_server_observer_ack_offset_count", &labels),
            None
        );
        lc.close().await.unwrap();
    });
}

/// Not in the Go tests.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_leader_controller_reports_the_follower_ack_offset_gauge() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let request = become_leader_request(
            1,
            3,
            &[("ack-gauge-follower", INVALID_TERM, INVALID_OFFSET)],
        );
        become_leader_with(&lc, &request).await.unwrap();
        let labels = ["follower=\"ack-gauge-follower\"", "shard=\"1\""];
        let ack_offset = metric("oxia_server_follower_ack_offset_count", &labels);
        assert_eq!(ack_offset, Some(INVALID_OFFSET as f64));

        new_term(&lc, 2).await.unwrap();
        assert_eq!(
            metric("oxia_server_follower_ack_offset_count", &labels),
            None
        );
        lc.close().await.unwrap();
    });
}

/// Not in the Go tests.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_leader_controller_reports_its_checksums_and_write_latency() {
    simulate(async |env| {
        let namespace = "leader-checksums";
        let lc = env.open_in(namespace).await;
        let checksum = [Feature::FEATURE_DB_CHECKSUM];
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &checksum).await.unwrap();
        write(&lc, "a").await.unwrap();

        let mut reader = lc.wal.reader(INVALID_OFFSET).unwrap();
        let mut buf = Vec::new();
        let entry_crc = reader.read_next(&mut buf).await.unwrap().payload_crc;
        assert_eq!(
            kv_metric("oxia_dataserver_wal_checksum_count", namespace),
            Some(f64::from(entry_crc))
        );
        assert!(kv_metric("oxia_dataserver_db_checksum_count", namespace).is_some());
        let writes = kv_metric("oxia_server_leader_write_latency_seconds_count", namespace);
        assert_eq!(writes, Some(2.0));
        lc.close().await.unwrap();
    });
}

/// Not in the Go tests.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_leader_controller_reports_the_checksums_of_the_entries_it_replays() {
    simulate(async |env| {
        let namespace = "leader-replayed-checksums";
        let checksum = Feature::FEATURE_DB_CHECKSUM;
        let entry = control_entry(0, feature_enable_values(&[checksum.into()]));
        let wal = env.wal.new_wal(namespace, SHARD, NoProvider).await.unwrap();
        let entry_crc = wal.append_async(&entry, None).await.unwrap();
        wal.sync().await.unwrap();
        wal.close().await.unwrap();

        let lc = env.open_in(namespace).await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[checksum]).await.unwrap();
        assert_eq!(
            kv_metric("oxia_dataserver_wal_checksum_count", namespace),
            Some(f64::from(entry_crc))
        );
        assert!(kv_metric("oxia_dataserver_db_checksum_count", namespace).is_some());
        lc.close().await.unwrap();
    });
}
