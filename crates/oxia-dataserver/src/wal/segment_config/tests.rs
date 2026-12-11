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

use oxia_runtime::Simulation;
use roble::sim::SimFs;

use super::*;
use crate::db::tests::Logs;
use crate::wal::ReadWriteSegment;
use crate::wal::codec::tests::{GO_LOGS_DIR, file_names};

/// The directory of the tests' log.
pub(in crate::wal) const DIR: &str = "wal";

/// The codec is the one of the segment's file, newest first, or the latest
/// one for a segment that has no file.
#[test]
fn test_segment_config_new_picks_codec_of_file() {
    simulate(async |fs| {
        let config = SegmentConfig::new(&fs, Path::new(DIR), 7).await.unwrap();
        assert_eq!(config.codec, Codec::LATEST);
        assert!(!config.exists);
        assert_eq!(config.txn_path, Path::new("wal/7.txnx"));
        assert_eq!(config.idx_path, Path::new("wal/7.idxx"));

        for codec in Codec::SUPPORTED.into_iter().rev() {
            create_file(
                &fs,
                &Path::new(DIR).join(format!("7{}", codec.txn_extension())),
                &[],
            )
            .await;
            let config = SegmentConfig::new(&fs, Path::new(DIR), 7).await.unwrap();
            assert_eq!(config.codec, codec);
            assert!(config.exists);
            assert_eq!(
                config.idx_path,
                Path::new(DIR).join(format!("7{}", codec.idx_extension()))
            );
        }
    });
}

#[test]
fn test_segment_config_new_fails_when_file_cannot_be_looked_for() {
    simulate(async |fs| {
        fs.fail_at(1);
        let err = SegmentConfig::new(&fs, Path::new(DIR), 0)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .starts_with("failed to look for segment file wal:"),
            "{err}"
        );
    });
}

/// The recovery reads the segment a chunk at a time, and finds the records
/// that run across chunks, whatever their size: a record larger than a chunk
/// too. Not in the Go tests, which map the segment.
#[test]
fn test_segment_config_recover_index_across_chunks() {
    simulate(async |fs| {
        let sizes = [SCAN_CHUNK - 100, 300, 2 * SCAN_CHUNK, 5, SCAN_CHUNK];
        let segment_size = u32::try_from(5 * SCAN_CHUNK).unwrap();
        let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, segment_size, 0, None)
            .await
            .unwrap();
        for (i, &size) in sizes.iter().enumerate() {
            rw.append(i as i64, &vec![i as u8 + 1; size]).unwrap();
        }
        let last_crc = rw.last_crc();
        rw.flush().await.unwrap();
        drop(rw);

        let config = SegmentConfig::new(&fs, Path::new(DIR), 0).await.unwrap();
        let disk = fs.open(&config.txn_path, Access::ReadOnly).await.unwrap();
        let len = disk.len().await.unwrap();
        let mut index = Vec::new();
        let recovery = config
            .recover_index(&disk, len, None, &mut index)
            .await
            .unwrap();
        assert_eq!(recovery.last_entry_offset, 4);
        assert_eq!(recovery.last_crc, last_crc);
        assert_eq!(recovery.discarded, None);
        let header = config.codec.header_size() as usize;
        let mut position = 0;
        for (i, &size) in sizes.iter().enumerate() {
            assert_eq!(position_at(&index, i) as usize, position, "record {i}");
            position += header + size;
        }
        assert_eq!(recovery.end as usize, position);
    });
}

/// A record whose length runs past the end of the file is cut short: above
/// the commit offset, the recovery discards it; at or below, it fails.
#[test]
fn test_segment_config_recover_index_record_past_file_end() {
    simulate(async |fs| {
        let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None)
            .await
            .unwrap();
        append_entries(&rw, 0..3);
        rw.flush().await.unwrap();
        drop(rw);
        let position = entry_position(Codec::V2, 0, 2);
        poke(
            &fs,
            Path::new("wal/0.txnx"),
            position,
            &u32::MAX.to_be_bytes(),
        )
        .await;

        let config = SegmentConfig::new(&fs, Path::new(DIR), 0).await.unwrap();
        let disk = fs.open(&config.txn_path, Access::ReadOnly).await.unwrap();
        let len = disk.len().await.unwrap();
        let recovery = config
            .recover_index(&disk, len, Some(1), &mut Vec::new())
            .await
            .unwrap();
        assert_eq!(recovery.last_entry_offset, 1);
        assert!(matches!(
            recovery.discarded,
            Some(codec::Error::Overflow { .. })
        ));
        let err = config
            .recover_index(&disk, len, Some(2), &mut Vec::new())
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Recovery { ref error, .. } if error.entry_offset == 2),
            "{err}"
        );
    });
}

/// A read of the segment that fails fails the recovery.
#[test]
fn test_segment_config_recover_index_fails_when_file_cannot_be_read() {
    simulate(async |fs| {
        let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None)
            .await
            .unwrap();
        append_entries(&rw, 0..3);
        rw.close().await.unwrap();
        let config = SegmentConfig::new(&fs, Path::new(DIR), 0).await.unwrap();
        let disk = fs.open(&config.txn_path, Access::ReadOnly).await.unwrap();
        fs.fail_at(1);
        let err = config
            .recover_index(&disk, 1025, None, &mut Vec::new())
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .starts_with("failed to read segment file wal/0.txnx"),
            "{err}"
        );
    });
}

/// The index file can't be read: the open of the segment fails, where a
/// missing or corrupted one is rebuilt.
#[test]
fn test_segment_config_read_index_fails_on_filesystem_errors() {
    simulate(async |fs| {
        let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None)
            .await
            .unwrap();
        append_entries(&rw, 0..3);
        rw.close().await.unwrap();
        let config = SegmentConfig::new(&fs, Path::new(DIR), 0).await.unwrap();
        assert_eq!(config.read_index(&fs).await.unwrap().unwrap().len(), 12);
        // Its open, then its read
        for n in [1, 2] {
            fs.fail_at(n);
            let err = config.read_index(&fs).await.unwrap_err();
            fs.stop_failing();
            assert!(
                err.to_string()
                    .starts_with("failed to decode segment index file wal/0.idxx"),
                "{err}"
            );
        }
    });
}

/// Removing a segment's files fails when the filesystem does, whichever
/// operation it is, but a file that isn't there.
#[test]
fn test_segment_config_remove_files_fails_on_filesystem_errors() {
    simulate(async |fs| {
        let config = SegmentConfig::new(&fs, Path::new(DIR), 0).await.unwrap();
        // Neither file is there
        config.remove_files(&fs).await.unwrap();
        for n in 1..=3 {
            fs.fail_at(n);
            let result = config.remove_files(&fs).await;
            fs.stop_failing();
            assert!(result.is_err(), "operation {n}");
        }
    });
}

/// Runs `test` on a simulated filesystem, in a simulation.
pub(in crate::wal) fn simulate<T>(test: impl AsyncFnOnce(SimFs) -> T) -> T {
    let simulation = Simulation::new(1);
    simulation.block_on(test(SimFs::new()))
}

/// Appends the entries `entry-<i>`, for `i` in `offsets`.
pub(in crate::wal) fn append_entries<F: Fs>(
    rw: &ReadWriteSegment<F>,
    offsets: std::ops::Range<i64>,
) {
    for i in offsets {
        rw.append(i, format!("entry-{i}").as_bytes()).unwrap();
    }
}

/// The payload of entry `offset`, as text.
pub(in crate::wal) async fn read_text<F: Fs>(rw: &ReadWriteSegment<F>, offset: i64) -> String {
    let mut buf = Vec::new();
    let record = rw.read(offset, &mut buf).await.unwrap();
    String::from_utf8(record.payload.to_vec()).unwrap()
}

/// The position of the record of entry `offset` in a segment from
/// `base_offset` that [`append_entries`] filled.
pub(in crate::wal) fn entry_position(codec: Codec, base_offset: i64, offset: i64) -> u32 {
    (base_offset..offset)
        .map(|i| codec.header_size() + format!("entry-{i}").len() as u32)
        .sum()
}

/// Writes `bytes` at `position` in the file `path`, as a corruption would.
pub(in crate::wal) async fn poke(fs: &SimFs, path: &Path, position: u32, bytes: &[u8]) {
    let disk = fs.open(path, Access::ReadWrite).await.unwrap();
    let (written, _) = disk
        .write(WriteBuf::new(bytes.to_vec()), u64::from(position), ())
        .await;
    written.unwrap();
    disk.sync(()).await.unwrap();
}

/// Flips the first byte of the payload of the record at `position`.
pub(in crate::wal) async fn corrupt_payload(fs: &SimFs, path: &Path, codec: Codec, position: u32) {
    let at = position + codec.header_size();
    let disk = fs.open(path, Access::ReadOnly).await.unwrap();
    let byte = read_exact(&disk, u64::from(at), 1).await.unwrap()[0];
    poke(fs, path, at, &[byte ^ 0xff]).await;
}

/// The bytes of the file `path`, as a reader sees them.
pub(in crate::wal) async fn file_bytes(fs: &SimFs, path: &Path) -> Vec<u8> {
    let disk = fs.open(path, Access::ReadOnly).await.unwrap();
    let len = disk.len().await.unwrap();
    read_exact(&disk, 0, len as u32).await.unwrap()
}

/// Creates the file `path`, holding `bytes`, and makes it durable.
pub(in crate::wal) async fn create_file(fs: &SimFs, path: &Path, bytes: &[u8]) {
    fs.mkdir_all(path.parent().unwrap()).await.unwrap();
    let disk = fs.create(path).await.unwrap();
    let (written, _) = disk.write(WriteBuf::new(bytes.to_vec()), 0, ()).await;
    written.unwrap();
    disk.sync(()).await.unwrap();
    fs.sync_dir(path.parent().unwrap()).await.unwrap();
}

/// Copies the log of the Go test of `shard` into `dir` of `fs`.
pub(in crate::wal) async fn copy_go_log(fs: &SimFs, shard: usize, dir: &Path) {
    let go_dir = Path::new(GO_LOGS_DIR).join(format!("shard-{shard}"));
    for name in file_names(&go_dir) {
        let bytes = fs::read(go_dir.join(&name)).unwrap();
        create_file(fs, &dir.join(name), &bytes).await;
    }
}

/// The lines that `run` logs about the log's segments, without their time.
pub(in crate::wal) fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    // As in test_db_process_write_logs_operations_at_debug_level: with a
    // second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::wal::"))
        .map(|line| line.trim_start().to_owned())
        .collect()
}
