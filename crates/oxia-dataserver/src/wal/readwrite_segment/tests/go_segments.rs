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

use std::path::Path;

use buffa::Message;
use roble::Fs;

use oxia_runtime::dst;
use roble::sim::SimFs;

use crate::wal::codec::Codec;
use crate::wal::codec::tests::{GO_LOG_SEGMENT_SIZE, GO_LOGS, go_log_entry};
use crate::wal::readwrite_segment::ReadWriteSegment;
use crate::wal::readwrite_segment::tests::fixtures::open;
use crate::wal::segment_config::tests::{DIR, copy_go_log, file_bytes};

/// The segments that the Rust log writes are the ones that the Go log writes,
/// byte for byte, index files too, for the same entries, rolling over to a
/// new segment when the next entry doesn't fit, with the chain of CRCs across
/// segments. The logs of `TestWalGolden`, in the latest format. Not in the Go
/// tests.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: reads Go test data through std")]
fn test_read_write_segment_writes_go_segments() {
    dst::test(|_| async move {
        let fs = SimFs::new();
        let (formats, entries) = GO_LOGS[0];
        assert!(formats.iter().all(|&codec| codec == Codec::LATEST));
        let go = Path::new("go");
        copy_go_log(&fs, 0, go).await;
        let segment_size = GO_LOG_SEGMENT_SIZE as u32;

        let mut base = 0;
        let mut rw = open(&fs, base, segment_size, None).await;
        for offset in 0..entries {
            let payload = go_log_entry(offset).encode_to_vec();
            if !rw.has_space(payload.len()) {
                let last_crc = rw.last_crc();
                rw.close().await.unwrap();
                base = offset;
                rw = ReadWriteSegment::open(
                    fs.clone(),
                    Path::new(DIR),
                    base,
                    segment_size,
                    last_crc,
                    None,
                )
                .await
                .unwrap();
            }
            rw.append(offset, &payload).unwrap();
        }
        rw.close().await.unwrap();

        let names: Vec<_> = fs
            .list(go)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        let written: Vec<_> = fs
            .list(Path::new(DIR))
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert_eq!(written, names);
        for name in names {
            assert_eq!(
                file_bytes(&fs, &Path::new(DIR).join(&name)).await,
                file_bytes(&fs, &go.join(&name)).await,
                "{}",
                name.display()
            );
        }
    });
}
