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

use super::fixtures::*;

#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_wal_golden() {
    simulate(async |fs, runtime| {
        for (shard, (formats, entries)) in GO_LOGS.into_iter().enumerate() {
            let dir = Path::new("logs").join(format!("shard-{shard}"));
            if formats[0] == Codec::V1 {
                create_file(
                    &fs,
                    &dir.join(format!("0{}", Codec::V1.txn_extension())),
                    &[],
                )
                .await;
            }
            let options = Options {
                segment_size: GO_LOG_SEGMENT_SIZE as u32,
                sync_data: true,
            };
            let wal = Wal::open(fs.clone(), runtime.clone(), &dir, options, None, &[])
                .await
                .unwrap();
            for offset in 0..entries {
                wal.append(&go_log_entry(offset)).await.unwrap();
            }
            wal.close().await.unwrap();

            let go = Path::new("go").join(format!("shard-{shard}"));
            copy_go_log(&fs, shard, &go).await;
            let names = file_names(&fs, &go).await;
            assert_eq!(file_names(&fs, &dir).await, names, "shard {shard}");
            for name in names {
                assert_eq!(
                    file_bytes(&fs, &dir.join(&name)).await,
                    file_bytes(&fs, &go.join(&name)).await,
                    "shard {shard}: {name}"
                );
            }
        }
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_wal_golden_on_file_fs() {
    let dir = TempDir::new("golden");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_, entries) = GO_LOGS[0];
        let options = Options {
            segment_size: GO_LOG_SEGMENT_SIZE as u32,
            sync_data: true,
        };
        let wal = Wal::open(FileFs, Runtime::compio(), &dir.0, options, None, &[])
            .await
            .unwrap();
        for offset in 0..entries {
            wal.append(&go_log_entry(offset)).await.unwrap();
        }
        wal.close().await.unwrap();

        let go = Path::new(GO_LOGS_DIR).join("shard-0");
        let mut names: Vec<_> = std::fs::read_dir(&go)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        let mut written: Vec<_> = std::fs::read_dir(&dir.0)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        written.sort();
        assert_eq!(written, names);
        for name in names {
            assert_eq!(
                std::fs::read(dir.0.join(&name)).unwrap(),
                std::fs::read(go.join(&name)).unwrap(),
                "{name:?}"
            );
        }
    });
}
