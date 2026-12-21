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

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;

use oxia_rt::{Instant, Runtime};
use roble::Fs;

use super::WalError;
use super::codec::Codec;
use super::file_io::{io_error, is_not_found};
use super::readonly_segment::ReadOnlySegment;
use super::segment_config::SegmentConfig;

const MAX_OPEN_SEGMENTS: usize = 5;

const MAX_OPEN_TIME: Duration = Duration::from_secs(5 * 60);

pub(super) struct ReadOnlySegments<F: Fs> {
    fs: F,
    runtime: Runtime,
    base_path: PathBuf,
    state: RefCell<State<F>>,
}

struct State<F: Fs> {
    all: BTreeSet<i64>,
    open: OpenSegments<F>,
}

// The open segments by base offset, with when each was opened.
type OpenSegments<F> = BTreeMap<i64, (Rc<ReadOnlySegment<F>>, Instant)>;

impl<F: Fs> std::fmt::Debug for ReadOnlySegments<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.borrow();
        f.debug_struct("ReadOnlySegments")
            .field("base_path", &self.base_path)
            .field("all", &state.all)
            .field("open", &state.open.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl<F: Fs> ReadOnlySegments<F> {
    pub(super) async fn open(fs: F, runtime: Runtime, base_path: &Path) -> Result<Self, WalError> {
        let mut all = list_segments(&fs, base_path).await?;
        all.pop();
        Ok(ReadOnlySegments {
            fs,
            runtime,
            base_path: base_path.to_path_buf(),
            state: RefCell::new(State {
                all: all.into_iter().collect(),
                open: BTreeMap::new(),
            }),
        })
    }

    pub(super) fn add(&self, base_offset: i64) {
        self.state.borrow_mut().all.insert(base_offset);
    }

    pub(super) async fn get(&self, offset: i64) -> Result<Rc<ReadOnlySegment<F>>, WalError> {
        let base_offset = {
            let state = self.state.borrow();
            let open = state.open.range(..=offset).next_back();
            if let Some((_, (segment, _))) = open
                && offset <= segment.last_offset()
            {
                return Ok(segment.clone());
            }
            match state.all.range(..=offset).next_back() {
                Some(base_offset) if open.is_some_and(|(open, _)| open == base_offset) => {
                    return Err(WalError::SegmentNotFound { offset });
                }
                Some(&base_offset) => base_offset,
                None => return Err(WalError::SegmentNotFound { offset }),
            }
        };

        let segment =
            Rc::new(ReadOnlySegment::open(self.fs.clone(), &self.base_path, base_offset).await?);
        let opened = self
            .state
            .borrow()
            .open
            .get(&base_offset)
            .map(|(opened, _)| opened.clone());
        if let Some(opened) = opened {
            release(segment).await?;
            return holding(opened, offset);
        }
        let evicted = {
            let mut state = self.state.borrow_mut();
            state
                .open
                .insert(base_offset, (segment.clone(), self.runtime.now()));
            evict(&mut state.open, self.runtime.now())
        };
        release_all(evicted).await?;
        holding(segment, offset)
    }

    /// The CRC of the last record of the segment that holds entry `offset`.
    pub(super) async fn last_crc(&self, offset: i64) -> Result<u32, WalError> {
        let segment = self.get(offset).await?;
        let last_crc = segment.last_crc();
        release(segment).await?;
        Ok(last_crc)
    }

    pub(super) async fn trim(
        &self,
        offset: i64,
        current: i64,
        before_delete: impl AsyncFnOnce() -> Result<(), WalError>,
    ) -> Result<(), WalError> {
        let Some(cutoff) = self.cutoff(offset, current) else {
            return Ok(());
        };
        before_delete().await?;

        let (trimmed, released) = {
            let mut state = self.state.borrow_mut();
            let kept = state.all.split_off(&(cutoff + 1));
            let trimmed = std::mem::replace(&mut state.all, kept);
            let kept = state.open.split_off(&(cutoff + 1));
            let released = std::mem::replace(&mut state.open, kept);
            (trimmed, released)
        };
        let mut result = release_all(released.into_values().map(|(s, _)| s).collect()).await;
        for base_offset in trimmed {
            let removed = self.remove_files(base_offset).await;
            result = result.and(removed);
        }
        let synced = self.fs.sync_dir(&self.base_path).await.map_err(io_error(
            "failed to sync the wal directory",
            &self.base_path,
        ));
        result.and(synced)
    }

    fn cutoff(&self, offset: i64, current: i64) -> Option<i64> {
        let state = self.state.borrow();
        let kept = if offset >= current {
            current
        } else {
            state
                .all
                .range(..=offset)
                .next_back()
                .copied()
                .unwrap_or(offset)
        };
        state.all.range(..kept).next_back().copied()
    }

    async fn remove_files(&self, base_offset: i64) -> Result<(), WalError> {
        let config = SegmentConfig::try_new(&self.fs, &self.base_path, base_offset).await?;
        let mut result = Ok(());
        for path in [&config.idx_path, &config.txn_path] {
            match self.fs.remove(path).await {
                Ok(()) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => {
                    result = result.and(Err(io_error("failed to remove segment file", path)(e)));
                }
            }
        }
        result
    }

    pub(super) async fn pop_highest(&self) -> Result<Option<Rc<ReadOnlySegment<F>>>, WalError> {
        let (base_offset, open) = {
            let mut state = self.state.borrow_mut();
            let Some(base_offset) = state.all.pop_last() else {
                return Ok(None);
            };
            (base_offset, state.open.remove(&base_offset))
        };
        match open {
            Some((segment, _)) => Ok(Some(segment)),
            None => Ok(Some(Rc::new(
                ReadOnlySegment::open(self.fs.clone(), &self.base_path, base_offset).await?,
            ))),
        }
    }

    pub(super) async fn close(&self) -> Result<(), WalError> {
        let open = {
            let mut state = self.state.borrow_mut();
            state.all.clear();
            std::mem::take(&mut state.open)
        };
        release_all(open.into_values().map(|(s, _)| s).collect()).await
    }
}

// Removes from `open` the segments opened more than MAX_OPEN_TIME before `now`,
// and the lowest ones past MAX_OPEN_SEGMENTS, and returns them to release.
fn evict<F: Fs>(open: &mut OpenSegments<F>, now: Instant) -> Vec<Rc<ReadOnlySegment<F>>> {
    let mut evicted = Vec::new();
    let keys: Vec<i64> = open.keys().copied().collect();
    for key in keys {
        let expired = now - open[&key].1 > MAX_OPEN_TIME;
        if expired || open.len() > MAX_OPEN_SEGMENTS {
            evicted.extend(open.remove(&key).map(|(s, _)| s));
        }
    }
    evicted
}

fn holding<F: Fs>(
    segment: Rc<ReadOnlySegment<F>>,
    offset: i64,
) -> Result<Rc<ReadOnlySegment<F>>, WalError> {
    if offset > segment.last_offset() {
        return Err(WalError::SegmentNotFound { offset });
    }
    Ok(segment)
}

pub(super) async fn release<F: Fs>(segment: Rc<ReadOnlySegment<F>>) -> Result<(), WalError> {
    match Rc::try_unwrap(segment) {
        Ok(segment) => segment.close().await,
        Err(_) => Ok(()),
    }
}

async fn release_all<F: Fs>(segments: Vec<Rc<ReadOnlySegment<F>>>) -> Result<(), WalError> {
    let mut result = Ok(());
    for segment in segments {
        let released = release(segment).await;
        result = result.and(released);
    }
    result
}

pub(super) async fn list_segments<F: Fs>(fs: &F, base_path: &Path) -> Result<Vec<i64>, WalError> {
    let files = match fs.list(base_path).await {
        Ok(files) => files,
        Err(e) if is_not_found(&e) => return Ok(Vec::new()),
        Err(e) => {
            return Err(io_error("failed to list files in wal directory", base_path)(e));
        }
    };
    let mut segments = Vec::new();
    for file in files {
        let name = file.name.to_string_lossy();
        for codec in Codec::SUPPORTED {
            if let Some(offset) = name.strip_suffix(codec.txn_extension()) {
                let offset = offset.parse().map_err(|_| WalError::InvalidSegmentName {
                    path: base_path.join(&file.name),
                })?;
                segments.push(offset);
            }
        }
    }
    segments.sort_unstable();
    Ok(segments)
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "test/readonly_segments.rs"]
pub mod tests;
