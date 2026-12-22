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

use std::fs;

use oxia_rt::Runtime;

use super::*;
use crate::tests::{OPTIONS, append_entries, run, temp_dir};
use crate::trimmer::tests::FakeProvider;

fn factory(runtime: &Runtime, dir: &Path) -> Factory {
    Factory::new(
        runtime.clone(),
        FactoryOptions {
            base_dir: dir.to_path_buf(),
            log: Options {
                segment_size: 0,
                ..OPTIONS
            },
            ..FactoryOptions::default()
        },
    )
}

fn provider(commit: i64) -> Rc<FakeProvider> {
    let provider = Rc::new(FakeProvider::default());
    provider.commit.set(commit);
    provider
}

#[test]
fn test_factory_new_wal() {
    let dir = temp_dir();
    run(async |runtime| {
        let factory = factory(&runtime, dir.path());
        assert_eq!(
            factory.options.log.segment_size,
            Options::default().segment_size
        );
        let wal = factory.new_wal("default", 3, provider(-1)).await.unwrap();
        append_entries(&wal, 0..2, "A").await;
        wal.close().await.unwrap();
        assert!(dir.path().join("default/shard-3/0.txnx").exists());
    });
}

#[test]
fn test_factory_new_wal_rejects_invalid_namespace() {
    let dir = temp_dir();
    run(async |runtime| {
        let factory = factory(&runtime, dir.path());
        let error = factory.new_wal("../x", 1, provider(-1)).await.unwrap_err();
        assert!(
            matches!(error, WalError::InvalidNamespace { .. }),
            "{error}"
        );
    });
}

#[test]
fn test_factory_splits_the_memory_between_its_logs() {
    let dir = temp_dir();
    run(async |runtime| {
        let factory = factory(&runtime, dir.path());
        let first = factory.new_wal("default", 1, provider(-1)).await.unwrap();
        let second = factory.new_wal("default", 2, provider(-1)).await.unwrap();
        assert_eq!(first.options.memory_limit, DEFAULT_MEMORY_LIMIT);
        assert_eq!(second.options.memory_limit, DEFAULT_MEMORY_LIMIT / 2);
        assert_eq!(factory.open_logs.get(), 2);
        second.close().await.unwrap();
        drop(second);
        assert_eq!(factory.open_logs.get(), 1);
        first.close().await.unwrap();
    });
}

#[test]
fn test_factory_new_wal_recovers_by_the_commit_offset() {
    let dir = temp_dir();
    run(async |runtime| {
        let factory = factory(&runtime, dir.path());
        let wal = factory.new_wal("default", 1, provider(-1)).await.unwrap();
        append_entries(&wal, 0..3, "A").await;
        wal.close().await.unwrap();
    });
    let segment = dir.path().join("default/shard-1/0.txnx");
    let mut bytes = fs::read(&segment).unwrap();
    let size = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
    let last = 2 * (12 + size);
    bytes[last + 12] ^= 0xff;
    fs::write(&segment, bytes).unwrap();
    run(async |runtime| {
        let factory = factory(&runtime, dir.path());
        let error = factory
            .new_wal("default", 1, provider(2))
            .await
            .unwrap_err();
        assert!(matches!(error, WalError::Corrupt { .. }), "{error}");
        let wal = factory.new_wal("default", 1, provider(1)).await.unwrap();
        assert_eq!(wal.last_offset(), 1);
        wal.close().await.unwrap();
    });
}
