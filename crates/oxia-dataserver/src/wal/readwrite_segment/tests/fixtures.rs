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
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use roble::sim::SimFs;

use crate::wal::codec::Codec;
use crate::wal::readwrite_segment::ReadWriteSegment;
use crate::wal::segment_config::tests::DIR;

pub(in crate::wal::readwrite_segment) const TXN: &str = "wal/0.txnx";
pub(in crate::wal::readwrite_segment) const IDX: &str = "wal/0.idxx";

/// Opens the segment of `base_offset` in [`DIR`].
pub(in crate::wal::readwrite_segment) async fn open(
    fs: &SimFs,
    base_offset: i64,
    segment_size: u32,
    commit_offset: Option<i64>,
) -> ReadWriteSegment<SimFs> {
    ReadWriteSegment::open(
        fs.clone(),
        Path::new(DIR),
        base_offset,
        segment_size,
        0,
        commit_offset,
    )
    .await
    .unwrap()
}

/// The V2 record of entry `entry-<i>`, chained after none: the first record
/// of a log.
pub(in crate::wal::readwrite_segment) fn file_record(i: i64) -> Vec<u8> {
    let mut record = Vec::new();
    Codec::V2.append_record(&mut record, 0, format!("entry-{i}").as_bytes());
    record
}

/// Runs `future`, polling it again each time that it waits on the disk, and
/// runs `wait` while it waits, with the number of the wait, from 1. Returns
/// its output, and how many times it waited.
pub(in crate::wal::readwrite_segment) async fn run_with_disk_waits<T>(
    fs: &SimFs,
    future: impl Future<Output = T>,
    mut wait: impl AsyncFnMut(usize),
) -> (T, usize) {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    let mut waits = 0;
    fs.pause_at(1);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return (output, waits);
        }
        waits += 1;
        wait(waits).await;
        // The operation that it waits on runs when it is polled again: the
        // next one waits
        fs.pause_at(2);
    }
}

pub(in crate::wal::readwrite_segment) fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}
