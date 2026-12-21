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

use roble::FileFs;
use roble::sim::SimFs;

use super::*;
use crate::log::tests::{append_entries, expected, simulate};
use crate::readonly_segments::list_segments;
use crate::readonly_segments::tests::TempDir;
use crate::trimmer::tests::{
    CHECK_INTERVAL, Provider, RETENTION, append, append_around, eventually,
};
use crate::{DEFAULT_CHECK_INTERVAL, DEFAULT_RETENTION, INVALID_OFFSET};

const BASE_DIR: &str = "wal";

#[test]
fn test_factory_new_wal() {
    simulate(async |fs, runtime| {
        let factory = factory(&fs, &runtime);
        let wal = factory
            .new_wal("default", 1, Provider::default())
            .await
            .unwrap();
        assert!(!wal.reverse_reader().has_next());
        assert!(!wal.reader(INVALID_OFFSET).unwrap().has_next());
        wal.close().await.unwrap();
    });
}

#[test]
fn test_factory_new_wal_rejects_invalid_namespace() {
    simulate(async |fs, runtime| {
        let err = factory(&fs, &runtime)
            .new_wal("../escape", 1, Provider::default())
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::InvalidNamespace { .. }), "{err}");
        assert!(err.to_string().contains("path traversal"), "{err}");
    });
}

#[test]
fn test_factory_new_wal_in_shard_directory() {
    simulate(async |fs, runtime| {
        let provider = Provider::default();
        let wal = factory(&fs, &runtime)
            .new_wal("ns", 7, provider.clone())
            .await
            .unwrap();
        append(&wal, 0..=2, runtime.system_time()).await;
        wal.close().await.unwrap();
        let dir = Path::new(BASE_DIR).join("ns").join("shard-7");
        assert_eq!(list_segments(&fs, &dir).await.unwrap(), [0]);
        assert!(provider.commit_offset_calls.get() > 0);
    });
}

#[test]
fn test_factory_new_wal_fails_when_log_cannot_be_opened() {
    simulate(async |fs, runtime| {
        fs.fail_at(1);
        let err = factory(&fs, &runtime)
            .new_wal("ns", 1, Provider::default())
            .await
            .unwrap_err();
        fs.stop_failing();
        assert!(matches!(err, WalError::Io { .. }), "{err}");
    });
}

#[test]
fn test_factory_new_wal_trims_until_closed() {
    simulate(async |fs, runtime| {
        let provider = Provider::default();
        let wal = factory(&fs, &runtime)
            .new_wal("default", 1, provider.clone())
            .await
            .unwrap();
        append_around(&wal, runtime.system_time()).await;

        eventually(&runtime, || wal.first_offset() == 49).await;
        assert!(provider.flushes.get() > 0);

        // The close stops the trimmer: ten passes go by without one
        wal.close().await.unwrap();
        let calls = provider.commit_offset_calls.get();
        runtime.sleep(CHECK_INTERVAL * 10).await;
        assert_eq!(provider.commit_offset_calls.get(), calls);
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_factory_on_file_fs() {
    let dir = TempDir::new("factory");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        // The entries' timestamps are 0, which the trimming would find past
        // any retention by the system's clock: it runs every 10 minutes.
        let options = FactoryOptions {
            base_dir: dir.0.clone(),
            log: options().log,
            trimmer: TrimmerOptions::default(),
        };
        let factory = Factory::new(FileFs, Runtime::compio(), options);
        let wal = factory
            .new_wal("default", 3, Provider::default())
            .await
            .unwrap();
        append_entries(&wal, 0..100, "entry").await;
        wal.close().await.unwrap();

        let wal = factory
            .new_wal("default", 3, Provider::default())
            .await
            .unwrap();
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, 99));
        let mut reader = wal.reader(INVALID_OFFSET).unwrap();
        let mut values = Vec::new();
        let mut buf = Vec::new();
        while reader.has_next() {
            let record = reader.read_next(&mut buf).await.unwrap();
            let entry = <oxia_proto::replication::LogEntry as buffa::Message>::decode_from_slice(
                record.payload,
            )
            .unwrap();
            values.push(String::from_utf8(entry.value).unwrap());
        }
        assert_eq!(values, expected(0..100, "entry"));
        wal.delete().await.unwrap();
        assert!(dir.0.join("default").join("shard-3").is_dir());
    });
}

#[test]
fn test_factory_uses_default_segment_size_for_zero() {
    simulate(async |fs, runtime| {
        let mut options = options();
        options.log.segment_size = 0;
        let factory = Factory::new(fs, runtime, options);
        assert_eq!(factory.options.log, Options::default());
    });
}

#[test]
fn test_factory_options_default() {
    assert_eq!(
        FactoryOptions::default(),
        FactoryOptions {
            base_dir: PathBuf::from("data/wal"),
            log: Options {
                segment_size: 64 * 1024 * 1024,
                sync_data: true,
            },
            trimmer: TrimmerOptions {
                retention: DEFAULT_RETENTION,
                check_interval: DEFAULT_CHECK_INTERVAL,
            },
        }
    );
}

fn options() -> FactoryOptions {
    FactoryOptions {
        base_dir: PathBuf::from(BASE_DIR),
        log: Options {
            segment_size: 1024,
            sync_data: true,
        },
        trimmer: TrimmerOptions {
            retention: RETENTION,
            check_interval: CHECK_INTERVAL,
        },
    }
}

fn factory(fs: &SimFs, runtime: &Runtime) -> Factory<SimFs> {
    Factory::new(fs.clone(), runtime.clone(), options())
}
