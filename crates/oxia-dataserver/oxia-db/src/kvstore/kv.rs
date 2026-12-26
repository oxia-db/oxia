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

use oxia_key::compare::Encoder;
use oxia_metrics::{Counter, Histogram, LatencyHistogram};
use roble::{Db, Fs};

use super::write_batch::WriteBatch;
use crate::DbError;
use crate::kvstore::Comparison;

/// Which keys a read returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct IteratorConfig {
    /// Whether the internal keys are returned, the keys that Oxia keeps for
    /// itself.
    pub(crate) include_internal_keys: bool,
}

impl IteratorConfig {
    /// The regular keys only.
    pub(crate) const NO_INTERNAL_KEYS: IteratorConfig = IteratorConfig {
        include_internal_keys: false,
    };

    /// The internal keys too.
    pub(crate) const SHOW_INTERNAL_KEYS: IteratorConfig = IteratorConfig {
        include_internal_keys: true,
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
        }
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

    /// Closes the store and removes its files. Its directory is left behind,
    /// empty: roble's filesystem doesn't remove one.
    pub(crate) async fn delete(self) -> Result<(), DbError> {
        self.db.destroy().await?;
        Ok(())
    }

    /// The bytes that the files of the store take.
    pub(crate) async fn disk_usage(&self) -> Result<u64, DbError> {
        Ok(self.db.disk_usage().await?)
    }
}
