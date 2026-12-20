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

// Not in the Go tests, which don't test the scheduler.

use buffa::{Message, MessageView};
use oxia_proto::replication::{
    BecomeLeaderRequest, BecomeLeaderRequestView, NewTermOptions, NewTermRequest,
    NewTermRequestView,
};
use oxia_runtime::dst;
use roble::sim::SimFs;
use std::future::pending;

use oxia_common::rpc::connection::TcpDialer;

use super::*;
use crate::controller::lead::leader_controller::LeaderController;
use crate::controller::shards_director::ShardDirector;
use crate::db::kvstore::{Factory, FactoryOptions, StoreEnv};
use crate::router::inbox::inbox;
use crate::router::shards::Shards;
use crate::router::stream::CoreId;
use crate::router::table::Update;
use crate::rpc::rpc_provider::ReplicationRpcProvider;
use crate::wal;

const NAMESPACE: &str = "default";
const INTERVAL: Duration = Duration::from_secs(60);

type Director = ShardsDirector<SimFs, ReplicationRpcProvider>;
type Leader = LeaderController<SimFs, ReplicationRpcProvider>;

/// Each tick proposes a record of the checksum to the leaders whose database
/// has `FEATURE_DB_CHECKSUM` enabled, and to no other.
#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_checksum_scheduler_record_checksums() {
    simulate(async |runtime, director, shards| {
        let with = lead(&shards, 1, &[Feature::FEATURE_DB_CHECKSUM]).await;
        let without = lead(&shards, 2, &[]).await;
        let (with_head, without_head) = (head(&with).await, head(&without).await);
        let scheduler = ChecksumScheduler::new(runtime.clone(), INTERVAL, &director);
        runtime.spawn(scheduler.run()).detach();

        runtime.sleep(INTERVAL / 2).await;
        assert_eq!(head(&with).await, with_head);
        runtime.sleep(INTERVAL).await;
        assert_eq!(head(&with).await, with_head + 1);
        runtime.sleep(INTERVAL).await;
        assert_eq!(head(&with).await, with_head + 2);
        assert_eq!(head(&without).await, without_head);
        close(&shards, &[1, 2]).await;
    });
}

/// A leader that closed is no longer one of the director's.
#[test]
fn test_checksum_scheduler_skips_closed_leaders() {
    simulate(async |runtime, director, shards| {
        lead(&shards, 1, &[Feature::FEATURE_DB_CHECKSUM]).await;
        assert_eq!(director.all_leaders().len(), 1);
        close(&shards, &[1]).await;
        assert!(director.all_leaders().is_empty());
        let scheduler = ChecksumScheduler::new(runtime.clone(), INTERVAL, &director);
        scheduler.record_checksums(&director);
    });
}

/// A tick that the scheduler misses is dropped, as Go's ticker drops it:
/// the next comes an interval after the late one.
#[test]
fn test_checksum_scheduler_run_drops_the_ticks_it_misses() {
    Runtime::block_on_compio(async |runtime| {
        let (director, shards) = director(&runtime);
        let leader = lead(&shards, 1, &[Feature::FEATURE_DB_CHECKSUM]).await;
        let start = head(&leader).await;
        let interval = Duration::from_millis(200);
        let scheduler = ChecksumScheduler::new(runtime.clone(), interval, &director);
        runtime.spawn(scheduler.run()).detach();
        runtime.sleep(interval / 4).await;

        std::thread::sleep(interval * 5 / 2);
        runtime.sleep(interval / 4).await;
        assert_eq!(head(&leader).await, start + 1);
        close(&shards, &[1]).await;
    })
    .unwrap();
}

/// The scheduler ends once the director is gone.
#[test]
fn test_checksum_scheduler_run_ends_with_the_director() {
    simulate(async |runtime, director, shards| {
        let scheduler = ChecksumScheduler::new(runtime.clone(), INTERVAL, &director);
        let run = runtime.spawn(scheduler.run());
        drop((director, shards));
        run.await;
    });
}

fn simulate(
    test: impl AsyncFn(Runtime, Rc<Director>, Rc<Shards<ShardDirector<SimFs, ReplicationRpcProvider>>>)
    + Sync,
) {
    let test = &test;
    dst::test(|runtime| async move {
        let (director, shards) = director(&runtime);
        test(runtime, director, shards).await;
    });
}

fn director(
    runtime: &Runtime,
) -> (
    Rc<Director>,
    Rc<Shards<ShardDirector<SimFs, ReplicationRpcProvider>>>,
) {
    let fs = SimFs::new();
    let kv = Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        FactoryOptions {
            data_dir: "data".into(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    );
    let wal = wal::Factory::new(
        fs,
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: "wal".into(),
            ..wal::FactoryOptions::default()
        },
    );
    let rpc = ReplicationRpcProvider::new(runtime.clone(), None, Rc::new(TcpDialer), String::new);
    let director = ShardsDirector::new(runtime.clone(), Rc::new(kv), wal, rpc, Rc::default());
    let shards = Shards::new(CoreId(0), inbox().0, {
        let director = Rc::clone(&director);
        move |shard, entry| director.new_shard(shard, entry)
    });
    (director, shards)
}

async fn lead(
    shards: &Rc<Shards<ShardDirector<SimFs, ReplicationRpcProvider>>>,
    shard: i64,
    features: &[Feature],
) -> Rc<Leader> {
    shards.take(Update::Added {
        shard,
        core: CoreId(0),
    });
    let leader = shards
        .running(shard)
        .unwrap()
        .get_or_create_leader(NAMESPACE, None)
        .await
        .unwrap();
    let features: Vec<_> = features.iter().map(|f| (*f).into()).collect();
    let new_term = NewTermRequest {
        shard,
        term: 1,
        options: NewTermOptions {
            features: features.clone(),
            ..NewTermOptions::default()
        }
        .into(),
        ..NewTermRequest::default()
    }
    .encode_to_vec();
    leader
        .new_term(&NewTermRequestView::decode_view(&new_term).unwrap())
        .await
        .unwrap();
    let become_leader = BecomeLeaderRequest {
        shard,
        term: 1,
        replication_factor: 1,
        features_supported: features,
        ..BecomeLeaderRequest::default()
    }
    .encode_to_vec();
    leader
        .become_leader(
            &BecomeLeaderRequestView::decode_view(&become_leader).unwrap(),
            pending(),
        )
        .await
        .unwrap();
    leader
}

async fn head(leader: &Leader) -> i64 {
    leader.get_status().await.head_offset
}

async fn close(shards: &Rc<Shards<ShardDirector<SimFs, ReplicationRpcProvider>>>, ids: &[i64]) {
    for id in ids {
        shards.running(*id).unwrap().close_controller().await;
    }
}
