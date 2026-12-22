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

pub(in crate::log) use std::cell::Cell;
pub(in crate::log) use std::ops::Range;
pub(in crate::log) use std::path::{Path, PathBuf};
pub(in crate::log) use std::pin::pin;
pub(in crate::log) use std::rc::Rc;
pub(in crate::log) use std::task::{Context, Poll, Waker};

pub(in crate::log) use oxia_metrics::labels_for_shard;
pub(in crate::log) use roble::sim::SimFs;
pub(in crate::log) use roble::{Access, Disk, FileFs, WriteBuf};

pub(in crate::log) use buffa::Message;
pub(in crate::log) use oxia_metrics as metric;
pub(in crate::log) use oxia_proto::replication::LogEntry;
pub(in crate::log) use oxia_rt::Runtime;
pub(in crate::log) use roble::Fs;

pub(in crate::log) use crate::codec::Codec;
pub(in crate::log) use crate::codec::tests::{
    GO_LOG_SEGMENT_SIZE, GO_LOGS, GO_LOGS_DIR, go_log_entry,
};
pub(in crate::log) use crate::log::{CommitOffset, Wal};
pub(in crate::log) use crate::options::Options;
pub(in crate::log) use crate::readonly_segments::list_segments;
pub(in crate::log) use crate::readonly_segments::tests::TempDir;
pub(in crate::log) use crate::readwrite_segment::ReadWriteSegment;
pub(in crate::log) use crate::segment_config::tests::{
    DIR, Fault, FaultFs, INJECTED, capture_logs, copy_go_log, create_file, file_bytes,
};
pub(in crate::log) use crate::{INVALID_OFFSET, WalError};

pub const OPTIONS: Options = Options {
    segment_size: 4096,
    sync_data: true,
};

pub const NO_SYNC: Options = Options {
    segment_size: 4096,
    sync_data: false,
};

pub const SMALL: Options = Options {
    segment_size: 128,
    sync_data: false,
};

pub const PAYLOAD: &str = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

pub fn simulate<T>(test: impl AsyncFnOnce(SimFs, Runtime) -> T) -> T {
    Runtime::block_on_compio(|runtime| test(SimFs::new(), runtime)).expect("compio starts")
}

pub async fn open(fs: &SimFs, runtime: &Runtime, options: Options) -> Wal<SimFs> {
    Wal::open(
        fs.clone(),
        runtime.clone(),
        Path::new(DIR),
        options,
        None,
        &[],
    )
    .await
    .unwrap()
}

pub fn entry(offset: i64, value: &str) -> LogEntry {
    LogEntry {
        term: 1,
        offset,
        value: value.as_bytes().to_vec(),
        ..Default::default()
    }
}

pub async fn append_entries<F: Fs>(wal: &Wal<F>, offsets: Range<i64>, payload: &str) {
    for i in offsets {
        wal.append(&entry(i, &format!("{payload}-{i}")))
            .await
            .unwrap();
    }
}

pub async fn append_rolled_over(wal: &Wal<SimFs>) {
    append_entries(wal, 0..30, PAYLOAD).await;
    for i in 30..60 {
        wal.append_async(&entry(i, &format!("{PAYLOAD}-{i}")), None)
            .await
            .unwrap();
    }
    assert_eq!(wal.state.borrow().pending_close.len(), 1);
}

pub fn expected(offsets: Range<i64>, payload: &str) -> Vec<String> {
    offsets.map(|i| format!("{payload}-{i}")).collect()
}

pub async fn value<F: Fs>(wal: &Wal<F>, offset: i64) -> String {
    let mut buf = Vec::new();
    let record = wal.read(offset, &mut buf).await.unwrap();
    let entry = LogEntry::decode_from_slice(record.payload).unwrap();
    assert_eq!(entry.offset, offset);
    String::from_utf8(entry.value).unwrap()
}

pub async fn read_forward<F: Fs>(wal: &Wal<F>, after: i64) -> Vec<String> {
    read_all(wal.reader(after).unwrap()).await
}

pub async fn read_backward<F: Fs>(wal: &Wal<F>) -> Vec<String> {
    read_all(wal.reverse_reader()).await
}

pub async fn read_all<F: Fs>(mut reader: crate::Reader<'_, F>) -> Vec<String> {
    let mut values = Vec::new();
    let mut buf = Vec::new();
    while reader.has_next() {
        let record = reader.read_next(&mut buf).await.unwrap();
        let entry = LogEntry::decode_from_slice(record.payload).unwrap();
        values.push(String::from_utf8(entry.value).unwrap());
    }
    values
}

pub fn forget_recent<F: Fs>(wal: &Wal<F>) {
    wal.state.borrow_mut().recent.clear();
}

pub async fn values<F: Fs>(wal: &Wal<F>, offsets: Range<i64>) -> Vec<String> {
    let mut values = Vec::new();
    for offset in offsets {
        values.push(value(wal, offset).await);
    }
    values
}

pub async fn crcs<F: Fs>(wal: &Wal<F>, offsets: Range<i64>) -> Vec<(u32, u32)> {
    let mut crcs = Vec::new();
    let mut buf = Vec::new();
    for offset in offsets {
        let record = wal.read(offset, &mut buf).await.unwrap();
        crcs.push((record.previous_crc, record.payload_crc));
    }
    crcs
}

pub async fn crcs_chain<F: Fs>(wal: &Wal<F>, offsets: Range<i64>) {
    let crcs = crcs(wal, offsets).await;
    for pair in crcs.windows(2) {
        assert_eq!(pair[0].1, pair[1].0);
    }
}

pub fn txn_path(base_offset: i64) -> PathBuf {
    Path::new(DIR).join(format!("{base_offset}{}", Codec::V2.txn_extension()))
}

pub fn idx_path(base_offset: i64) -> PathBuf {
    Path::new(DIR).join(format!("{base_offset}{}", Codec::V2.idx_extension()))
}

pub async fn file_names(fs: &SimFs, dir: &Path) -> Vec<String> {
    fs.list(dir)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.name.to_str().unwrap().to_owned())
        .collect()
}

pub async fn lose_content(fs: &SimFs, base_offset: i64) {
    let len = file_bytes(fs, &txn_path(base_offset)).await.len();
    create_file(fs, &txn_path(base_offset), &vec![0; len]).await;
    let _ = fs.remove(&idx_path(base_offset)).await;
}

pub async fn corrupt(fs: &SimFs, path: &Path, payload: &[u8]) {
    let bytes = file_bytes(fs, path).await;
    let position = bytes
        .windows(payload.len())
        .position(|window| window == payload)
        .unwrap();
    let disk = fs.open(path, Access::ReadWrite).await.unwrap();
    let flipped = vec![bytes[position] ^ 0xff];
    let (written, _) = disk
        .write(WriteBuf::new(flipped), position as u64, ())
        .await;
    written.unwrap();
    disk.sync(()).await.unwrap();
    disk.close().await.unwrap();
}

pub fn preceding_last(segments: &[i64]) -> i64 {
    segments[segments.len() - 1] - 1
}

pub async fn write_with_lost_preceding(fs: &SimFs, runtime: &Runtime) -> Vec<i64> {
    let wal = open(fs, runtime, SMALL).await;
    append_entries(&wal, 0..30, "v").await;
    wal.close().await.unwrap();
    let segments = list_segments(fs, Path::new(DIR)).await.unwrap();
    assert!(segments.len() >= 3);
    lose_content(fs, segments[segments.len() - 2]).await;
    segments
}

pub fn expected_entries(offsets: Range<i64>) -> Vec<String> {
    offsets.map(|_| PAYLOAD.to_owned()).collect()
}

pub fn poll_now<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

pub async fn fill_segment(wal: &Wal<SimFs>) -> i64 {
    let mut offset = wal.state.borrow().last_appended + 1;
    let len = entry(offset, PAYLOAD).encoded_len() as usize;
    while wal.current().unwrap().has_space(len) {
        wal.append(&entry(offset, PAYLOAD)).await.unwrap();
        offset += 1;
    }
    offset
}

/// Fills the segment as [`fill_segment`] does, without syncing the entries:
/// the segment holds their records, and its file doesn't yet.
pub async fn fill_segment_unsynced(wal: &Wal<SimFs>) -> i64 {
    let mut offset = wal.state.borrow().last_appended + 1;
    let len = entry(offset, PAYLOAD).encoded_len() as usize;
    while wal.current().unwrap().has_space(len) {
        wal.append_async(&entry(offset, PAYLOAD), None)
            .await
            .unwrap();
        offset += 1;
    }
    offset
}

pub fn wal_metric(name: &str, namespace: &str) -> Option<f64> {
    let namespace = format!("oxia_namespace=\"{namespace}\"");
    metric::gather().lines().find_map(|line| {
        let (series, value) = line.rsplit_once(' ')?;
        let labels = series.strip_prefix(name)?.strip_prefix('{')?;
        labels.contains(&namespace).then(|| value.parse().unwrap())
    })
}

impl<F: Fs> Wal<F> {
    pub async fn hold_syncs(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.syncs.lock().await
    }
}
