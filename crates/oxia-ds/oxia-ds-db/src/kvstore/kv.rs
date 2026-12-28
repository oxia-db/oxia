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

//! The store itself, as Go's `KV`.

use std::cell::Cell;
use std::ops::Bound;
use std::path::PathBuf;
use std::rc::Rc;

use oxia_key::compare::Encoder;
use oxia_metrics::{Counter, Histogram, LatencyHistogram};
use roble::{Db, Fs, Scan};

use super::formats::{remove_stale_backup, sync_replacement};
use super::iterators::{KeyIter, PrefixIter};
use super::write_batch::WriteBatch;
use super::{Comparison, Snapshot, remove_all, snapshot};
use crate::DbError;

/// Which keys a read returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct IteratorConfig {
    /// Whether the internal keys are returned, the keys that Oxia keeps for
    /// itself.
    pub(crate) include_internal_keys: bool,
    /// Whether a range scan returns the key of its upper bound. An empty upper
    /// bound is then the empty key, rather than no bound.
    pub(crate) include_upper_bound: bool,
}

impl IteratorConfig {
    /// The regular keys only.
    pub(crate) const NO_INTERNAL_KEYS: IteratorConfig = IteratorConfig {
        include_internal_keys: false,
        include_upper_bound: false,
    };

    /// The internal keys too.
    pub(crate) const SHOW_INTERNAL_KEYS: IteratorConfig = IteratorConfig {
        include_internal_keys: true,
        include_upper_bound: false,
    };
}

/// The working space of [`Kv::get`], which the caller keeps from one read to
/// the next: once its buffers have grown to the size of the keys and values, a
/// read allocates nothing (D39), unless it reads past the internal keys on a
/// snapshot, which allocates to make the snapshot.
#[derive(Debug, Default)]
pub(crate) struct GetBuf {
    /// The read of the store, or of the snapshot that reads past the internal
    /// keys.
    pub(super) read: roble::GetBuf,
    /// The key read, encoded, then the key found, decoded, when the decoding
    /// is not the key itself.
    pub(super) encoded: Vec<u8>,
    pub(super) key: Vec<u8>,
}

impl GetBuf {
    /// Working space that hasn't been used yet.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// The key that the last read found.
    pub(crate) fn key(&self) -> &[u8] {
        &self.key
    }

    /// Its value.
    pub(crate) fn value(&self) -> &[u8] {
        self.read.value()
    }
}

/// The store of a shard, open.
#[derive(Debug)]
pub(crate) struct Kv<F: Fs> {
    pub(super) db: Db<F>,
    pub(super) encoder: Encoder,
    pub(super) fs: F,
    pub(super) dir: PathBuf,
    pub(super) snapshots_dir: PathBuf,
    pub(super) snapshot_counter: Rc<Cell<i64>>,
    pub(super) batch_commit_latency: LatencyHistogram,
    pub(super) read_latency: LatencyHistogram,
    pub(super) write_bytes: Counter,
    pub(super) write_count: Counter,
    pub(super) read_bytes: Counter,
    pub(super) read_count: Counter,
    pub(super) write_errors: Counter,
    pub(super) read_errors: Counter,
    pub(super) batch_size_histo: Histogram,
    pub(super) batch_count_histo: Histogram,
}

impl<F: Fs> Kv<F> {
    /// The encoding of the keys in the store.
    pub(crate) fn encoder(&self) -> Encoder {
        self.encoder
    }

    /// A batch of writes to the store.
    pub(crate) fn write_batch(&self) -> WriteBatch<'_, F> {
        WriteBatch {
            kv: self,
            batch: self.db.indexed_batch(),
            encoder: self.encoder,
            key: Vec::new(),
            end: Vec::new(),
            prefix: Vec::new(),
        }
    }

    /// Reads the value of `key`, one that the database keeps for itself, into `buf`, and returns
    /// whether there is one.
    pub(crate) async fn get_equal(&self, key: &[u8], buf: &mut GetBuf) -> Result<bool, DbError> {
        let config = IteratorConfig::NO_INTERNAL_KEYS;
        self.get(key, Comparison::Equal, config, buf).await
    }

    /// Reads the key that `comparison` finds from `key` into `buf`, and
    /// returns whether there is one. On `true`, [`GetBuf::key`] and
    /// [`GetBuf::value`] hold the key found and its value.
    ///
    /// `Equal` and the exact match of `Floor` find an internal key too.
    /// Otherwise, the internal keys are left out unless `config` shows them.
    /// The comparison is roble's: one read, at one point in time, which
    /// allocates nothing once `buf` has grown (D39). A read that lands on an
    /// internal key it leaves out, with regular keys on their other side, is
    /// made again on a snapshot, which jumps over them at one point in time
    /// too: it reads into `buf` as well, and allocates only to make the
    /// snapshot.
    pub(crate) async fn get(
        &self,
        key: &[u8],
        comparison: Comparison,
        config: IteratorConfig,
        buf: &mut GetBuf,
    ) -> Result<bool, DbError> {
        let _timer = self.read_latency.timer();
        self.read_count.inc();
        let found = self.get_into(key, comparison, config, buf).await;
        match &found {
            Ok(true) => self.read_bytes.add(buf.value().len() as u64),
            Ok(false) => {}
            Err(_) => self.read_errors.inc(),
        }
        found
    }

    async fn get_into(
        &self,
        key: &[u8],
        comparison: Comparison,
        config: IteratorConfig,
        buf: &mut GetBuf,
    ) -> Result<bool, DbError> {
        let GetBuf {
            read,
            encoded,
            key: found,
        } = buf;
        found.clear();
        let mut k = self.encoder.encode(key, encoded);
        if let (start, None) = self.encoder.internal_key_range()
            && comparison == Comparison::Lower
            && !config.include_internal_keys
        {
            // They run to the end of the keyspace: below their start
            k = k.min(start);
        }
        if !self.db.get_into(k, comparison, read).await? {
            return Ok(false);
        }
        if comparison == Comparison::Equal {
            found.extend_from_slice(key);
            return Ok(true);
        }
        if !self.leaves_out(read.key(), k, comparison, config) {
            found.extend_from_slice(self.encoder.decode(read.key(), encoded));
            return Ok(true);
        }
        if !self
            .get_past_internal_keys(k, comparison, config, read)
            .await?
        {
            return Ok(false);
        }
        found.extend_from_slice(self.encoder.decode(read.key(), encoded));
        Ok(true)
    }

    /// Whether a read with `comparison` from the encoded key `k` leaves out
    /// the key `found`: an internal key, unless `config` shows them or it is the
    /// exact match of `Floor`.
    fn leaves_out(
        &self,
        found: &[u8],
        k: &[u8],
        comparison: Comparison,
        config: IteratorConfig,
    ) -> bool {
        !config.include_internal_keys
            && self.encoder.is_internal_key(found)
            && !(comparison == Comparison::Floor && found == k)
    }

    /// Makes a read with `comparison` from the encoded key `k` again on a
    /// snapshot, into `buf`, once a read of the store landed on an internal
    /// key that it leaves out, and jumps over the internal keys if it lands on
    /// one again. Returns whether it found a key. The jump and the read before
    /// it see the store at one point in time: with a read of the store each, a
    /// batch that commits between the two could move the key that each point
    /// in time has out of their sight.
    async fn get_past_internal_keys(
        &self,
        k: &[u8],
        comparison: Comparison,
        config: IteratorConfig,
        buf: &mut roble::GetBuf,
    ) -> roble::Result<bool> {
        let (start, end) = self.encoder.internal_key_range();
        let (past, how) = match comparison {
            Comparison::Ceiling | Comparison::Higher => match end {
                Some(end) => (end, Comparison::Ceiling),
                // They run to the end of the keyspace: the read found no key
                // after `k` but them
                None => return Ok(false),
            },
            _ => (start, Comparison::Lower),
        };
        let snapshot = self.db.snapshot()?;
        let found = snapshot.get_into(k, comparison, buf).await?;
        if found && self.leaves_out(buf.key(), k, comparison, config) {
            return snapshot.get_into(past, how, buf).await;
        }
        Ok(found)
    }

    /// The keys from `lower` up to `upper`, with their values, positioned on
    /// the first. An empty bound is no bound, except for an upper bound that
    /// `config` includes, which can be the empty key.
    pub(crate) async fn range_scan(
        &self,
        lower: &[u8],
        upper: &[u8],
        config: IteratorConfig,
    ) -> Result<KeyIter<F>, DbError> {
        let mut lower_buf = Vec::new();
        let lower = if lower.is_empty() {
            None
        } else {
            Some(self.encoder.encode(lower, &mut lower_buf))
        };
        let mut upper_buf = Vec::new();
        let successor;
        let upper = if config.include_upper_bound {
            // The smallest key after the bound's. Appending to the key rather
            // than to its encoding wouldn't do: with the hierarchical encoding,
            // a key ending in "//" would move to the next level
            successor = encoded_successor(self.encoder.encode(upper, &mut upper_buf));
            Some(successor.as_slice())
        } else if upper.is_empty() {
            None
        } else {
            Some(self.encoder.encode(upper, &mut upper_buf))
        };
        let scan = self.bounded_scan(lower, upper, config)?;
        let mut it = KeyIter::new(scan, self.encoder, config);
        it.first().await?;
        Ok(it)
    }

    /// The keys from `lower` up to `upper`, with their values, positioned on
    /// the last. An empty bound is no bound.
    pub(crate) async fn key_range_scan_reverse(
        &self,
        lower: &[u8],
        upper: &[u8],
        config: IteratorConfig,
    ) -> Result<KeyIter<F>, DbError> {
        let mut lower_buf = Vec::new();
        let lower = if lower.is_empty() {
            None
        } else {
            Some(self.encoder.encode(lower, &mut lower_buf))
        };
        let mut upper_buf = Vec::new();
        let upper = if upper.is_empty() {
            None
        } else {
            Some(self.encoder.encode(upper, &mut upper_buf))
        };
        let scan = self.bounded_scan(lower, upper, config)?;
        let mut it = KeyIter::new(scan, self.encoder, config);
        it.last().await?;
        Ok(it)
    }

    /// The keys that start with `prefix` and sort before `end`, or all of
    /// them if `end` is empty, internal keys included, as the store holds them
    /// now: the iterator is positioned with `seek_ge` or `seek_lt`, and its
    /// lookups read the other keys at the same point in time.
    pub(crate) fn key_prefix_iterator(
        &self,
        prefix: &[u8],
        end: &[u8],
    ) -> Result<PrefixIter<F>, DbError> {
        let ranges = self.encoder.prefix_ranges(prefix);
        let mut buf = Vec::new();
        let (lower, mut upper) = ranges.bounds();
        if !end.is_empty() {
            // An end before the keys with the prefix leaves none
            let end = self.encoder.encode(end, &mut buf);
            if end < lower {
                upper = Some(lower);
            } else if upper.is_none_or(|upper| end < upper) {
                upper = Some(end);
            }
        }
        let snapshot = self.db.snapshot()?;
        let scan = snapshot.range((Bound::Included(lower), bound(upper)))?;
        Ok(PrefixIter {
            snapshot,
            scan,
            encoder: self.encoder,
            ranges,
            key: Vec::new(),
            buf,
            found: roble::GetBuf::new(),
        })
    }

    /// The regular keys from the one that [`get`](Self::get) finds with
    /// `comparison`, which can't be `Equal`, moving away from `key`: with
    /// `next` for `Ceiling` and `Higher`, and with `prev` for `Floor` and
    /// `Lower`.
    pub(crate) async fn seek(
        &self,
        key: &[u8],
        comparison: Comparison,
    ) -> Result<KeyIter<F>, DbError> {
        self.read_count.inc();
        let mut buf = Vec::new();
        let k = self.encoder.encode(key, &mut buf);
        let successor;
        let (lower, upper) = match comparison {
            Comparison::Ceiling | Comparison::Higher => (Some(k), None),
            Comparison::Floor => {
                successor = encoded_successor(k);
                (None, Some(successor.as_slice()))
            }
            // Below the empty key, which leaves no key
            Comparison::Lower => (None, Some(k)),
            Comparison::Equal => return Err(DbError::UnsupportedSeek(comparison)),
        };
        let config = IteratorConfig::NO_INTERNAL_KEYS;
        let scan = self.bounded_scan(lower, upper, config)?;
        let mut it = KeyIter::new(scan, self.encoder, config);
        match comparison {
            Comparison::Ceiling | Comparison::Higher => {
                // The lower bound is the key itself, which Higher steps over
                if it.first().await? && comparison == Comparison::Higher && it.scan.key() == k {
                    it.next().await?;
                }
            }
            _ => {
                it.last().await?;
            }
        }
        Ok(it)
    }

    /// Visits the regular keys, with their values, in order from the stored
    /// key `start` on, until `visit` returns false. It returns the stored key
    /// to start the next scan from, right after the last key visited, or
    /// `None` if that was the last key. A stored key keeps its position, which
    /// the key decoded from it can lose (see [`Encoder::decode`]).
    pub(crate) async fn scan<E: From<DbError>>(
        &self,
        start: &[u8],
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<bool, E>,
    ) -> Result<Option<Vec<u8>>, E> {
        let config = IteratorConfig::NO_INTERNAL_KEYS;
        let scan = self
            .bounded_scan(Some(start), None, config)
            .map_err(DbError::from)?;
        let mut it = KeyIter::new(scan, self.encoder, config);
        let mut valid = it.first().await?;
        while valid {
            if !visit(it.key(), it.value())? {
                let next = encoded_successor(it.scan.key());
                return Ok(it.next().await?.then_some(next));
            }
            valid = it.next().await?;
        }
        Ok(None)
    }

    /// Writes what the memtable holds to a table.
    pub(crate) async fn flush(&self) -> Result<(), DbError> {
        self.db.flush().await?;
        Ok(())
    }

    /// Flushes the store, then closes it, even when the flush fails.
    pub(crate) async fn close(self) -> Result<(), DbError> {
        let flushed = self.db.flush().await;
        self.db.close().await?;
        flushed?;
        Ok(())
    }

    /// Closes the store and removes its files, once its directory is among the snapshots of the shard. So a deletion
    /// that stops leaves the store whole, or none: what is left goes with the
    /// [snapshots](crate::Factory::remove_snapshots), before the shard opens again.
    pub(crate) async fn delete(self) -> Result<(), DbError> {
        self.db.close().await?;
        let (fs, dir, snapshots_dir) = (&self.fs, &self.dir, &self.snapshots_dir);
        // An open takes a backup for the store if there is none
        remove_stale_backup(fs, snapshots_dir, dir).await?;
        let deleted = snapshots_dir.join("deleted");
        remove_all(fs, &deleted).await?;
        fs.mkdir_all(snapshots_dir).await?;
        fs.rename(dir, &deleted).await?;
        // Its place first: with both names, what removes the snapshots would empty the store there
        sync_replacement(fs, snapshots_dir, dir).await?;
        remove_all(fs, &deleted).await?;
        Ok(fs.sync_dir(&deleted).await?)
    }

    /// The bytes that the files of the store take.
    pub(crate) async fn disk_usage(&self) -> Result<u64, DbError> {
        Ok(self.db.disk_usage().await?)
    }

    /// Takes a snapshot of the store, as Go's `Snapshot`: a checkpoint of its
    /// files, with the marker of its key encoding, in a directory of its own
    /// under the snapshots of the data directory, while the store takes writes
    /// meanwhile. It flushes the store first, so that the snapshot holds every
    /// write committed before it. [`Snapshot::close`] removes its files.
    ///
    /// # Errors
    ///
    /// - [`DbError::SnapshotExists`]: the directory of the snapshot holds
    ///   files already.
    /// - [`DbError::Store`]: the flush, the checkpoint or the filesystem
    ///   failed, which can leave a part of the snapshot behind, as Go does,
    ///   until the server starts again.
    pub(crate) async fn snapshot(&self) -> Result<Snapshot<F>, DbError> {
        snapshot::new_snapshot(self).await
    }

    /// A scan of the encoded keys from `lower` up to `upper`. Unless `config`
    /// shows them, it leaves out the internal keys with the hierarchical
    /// encoding, where they run to the end of the keyspace: the regular keys
    /// all sort before them.
    fn bounded_scan(
        &self,
        lower: Option<&[u8]>,
        mut upper: Option<&[u8]>,
        config: IteratorConfig,
    ) -> roble::Result<Scan<F>> {
        if let (start, None) = self.encoder.internal_key_range()
            && !config.include_internal_keys
            && upper.is_none_or(|upper| start < upper)
        {
            upper = Some(start);
        }
        let lower = lower.map_or(Bound::Unbounded, Bound::Included);
        self.db.range((lower, bound(upper)))
    }
}

/// The smallest encoded key after `encoded`.
pub(super) fn encoded_successor(encoded: &[u8]) -> Vec<u8> {
    let mut successor = Vec::with_capacity(encoded.len() + 1);
    successor.extend_from_slice(encoded);
    successor.push(0);
    successor
}

/// An upper bound, which `None` leaves open.
pub(super) fn bound(upper: Option<&[u8]>) -> Bound<&[u8]> {
    upper.map_or(Bound::Unbounded, Bound::Excluded)
}
