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

//! The batch of a write, as Go's `WriteBatch`.

use std::ops::Bound;

use oxia_crc::Checksum;
use oxia_key::INTERNAL_KEY_PREFIX;
use oxia_key::compare::Encoder;
use roble::{Fs, GetBuf, IndexedBatch};

use super::iterators::KeyIter;
use super::kv::{IteratorConfig, Kv, bound};
use crate::DbError;
use crate::kvstore::Comparison;

/// A batch of writes to a store, which reads the store through them, and
/// applies them all at once when it commits. Dropping it discards it.
#[derive(Debug)]
pub(crate) struct WriteBatch<'a, F: Fs> {
    /// The store, whose metrics it records.
    pub(super) kv: &'a Kv<F>,
    pub(super) batch: IndexedBatch<'a, F>,
    pub(super) encoder: Encoder,
    /// The key of a write or of a read, or the lower bound of a range, encoded.
    pub(super) key: Vec<u8>,
    /// The upper bound of a range, encoded, or a key found, decoded.
    pub(super) end: Vec<u8>,
    /// The internal key prefix, encoded.
    pub(super) prefix: Vec<u8>,
    /// Where a read by the exact key, the read before a write, finds its value: one for all
    /// of them in the batch. An ordered lookup, as `find_lower`'s, makes its own answer.
    pub(super) found: GetBuf,
}

impl<F: Fs> WriteBatch<'_, F> {
    /// Puts `value` in `key`.
    pub(crate) fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        let put = self.batch.put(key, value);
        self.written(put)
    }

    /// Puts in `key` a value of `len` bytes, which `fill` writes into the
    /// batch: a message is encoded once, into the batch, rather than into a
    /// buffer that is then copied.
    pub(crate) fn put_with(
        &mut self,
        key: &[u8],
        len: usize,
        fill: impl FnOnce(&mut [u8]),
    ) -> Result<(), DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        let put = self.batch.put_with(key, len, fill);
        self.written(put)
    }

    /// Deletes `key`.
    pub(crate) fn delete(&mut self, key: &[u8]) -> Result<(), DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        let deleted = self.batch.delete(key);
        self.written(deleted)
    }

    /// Deletes the keys from `lower` up to `upper`. Fails unless `lower`
    /// encodes below `upper`: roble refuses the other ranges, which Pebble
    /// takes as nothing to delete (`docs/rust/2-architecture.md` §5).
    pub(crate) fn delete_range(&mut self, lower: &[u8], upper: &[u8]) -> Result<(), DbError> {
        let lower = self.encoder.encode(lower, &mut self.key);
        let upper = self.encoder.encode(upper, &mut self.end);
        let deleted = self.batch.delete_range(lower, upper);
        self.written(deleted)
    }

    /// The value of `key`, with the writes of the batch applied, or `None` if
    /// it has none.
    pub(crate) async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        match self
            .batch
            .get_into(key, Comparison::Equal, &mut self.found)
            .await
        {
            Ok(found) => Ok(found.then(|| self.found.value().to_vec())),
            Err(error) => {
                self.kv.read_errors.inc();
                Err(error.into())
            }
        }
    }

    /// The greatest key below `key`, internal keys included, with the writes
    /// of the batch applied, or `None` if there is none.
    pub(crate) async fn find_lower(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        let Some(found) = self.batch.get(key, Comparison::Lower).await? else {
            return Ok(None);
        };
        Ok(Some(
            self.encoder.decode(&found.key, &mut self.end).to_vec(),
        ))
    }

    /// The keys from `lower` up to `upper`, internal keys included, with their
    /// values, and with the writes of the batch as they are now, positioned on
    /// the first. An upper bound that encodes to the empty key is no bound.
    pub(crate) async fn range_scan(
        &mut self,
        lower: &[u8],
        upper: &[u8],
    ) -> Result<KeyIter<F>, DbError> {
        let (lower, upper) = scan_bounds(self.encoder, lower, upper, &mut self.key, &mut self.end);
        let scan = self.batch.range((Bound::Included(lower), bound(upper)))?;
        let mut it = KeyIter::new(scan, self.encoder, IteratorConfig::SHOW_INTERNAL_KEYS);
        it.first().await?;
        Ok(it)
    }

    /// Whether the range from `lower` up to `upper`, with the bounds read as
    /// [`range_scan`](Self::range_scan) reads them, can hold internal keys,
    /// and regular keys. It answers from the bounds alone, not from the keys
    /// stored.
    pub(crate) fn range_overlaps(&mut self, lower: &[u8], upper: &[u8]) -> (bool, bool) {
        let (lower, upper) = scan_bounds(self.encoder, lower, upper, &mut self.key, &mut self.end);
        if upper.is_some_and(|upper| lower >= upper) {
            return (false, false);
        }
        // Every internal key sorts at or after their prefix, with either
        // encoding, while the region of the hierarchical one starts lower: a
        // range that ends at the prefix holds no internal key. The regular
        // keys sort before the internal ones and, with the natural encoding,
        // after them too.
        let start = self.encoder.encode(INTERNAL_KEY_PREFIX, &mut self.prefix);
        let (_, end) = self.encoder.internal_key_range();
        let internal_keys =
            upper.is_none_or(|upper| start < upper) && end.is_none_or(|end| lower < end);
        let regular_keys =
            lower < start || end.is_some_and(|end| upper.is_none_or(|upper| end < upper));
        (internal_keys, regular_keys)
    }

    /// How many writes it holds.
    pub(crate) fn count(&self) -> u32 {
        self.batch.count()
    }

    /// The size of the writes it holds, in bytes.
    pub(crate) fn size(&self) -> usize {
        self.batch.len()
    }

    /// `init` updated with the bytes of the batch, which are the ones that Go
    /// builds for the same writes.
    pub(crate) fn checksum(&self, init: Checksum) -> Checksum {
        init.update(self.batch.as_bytes())
    }

    /// Applies the writes to the store.
    pub(crate) async fn commit(self) -> Result<(), DbError> {
        let kv = self.kv;
        let (count, size) = (u64::from(self.count()), self.size() as u64);
        kv.write_count.add(count);
        kv.write_bytes.add(size);
        kv.batch_count_histo.record(count);
        kv.batch_size_histo.record(size);
        let _timer = kv.batch_commit_latency.timer();
        let committed = self.batch.commit().await;
        if committed.is_err() {
            kv.write_errors.inc();
        }
        Ok(committed?)
    }

    fn written(&self, written: roble::Result<()>) -> Result<(), DbError> {
        if written.is_err() {
            self.kv.write_errors.inc();
        }
        Ok(written?)
    }
}

/// The bounds of a batch's range scan, encoded into the buffers. An upper
/// bound that encodes to the empty key is no bound: only the natural encoding
/// encodes a key to it, the empty key.
fn scan_bounds<'a>(
    encoder: Encoder,
    lower: &'a [u8],
    upper: &'a [u8],
    lower_buf: &'a mut Vec<u8>,
    upper_buf: &'a mut Vec<u8>,
) -> (&'a [u8], Option<&'a [u8]>) {
    let lower = encoder.encode(lower, lower_buf);
    let upper = encoder.encode(upper, upper_buf);
    (lower, (!upper.is_empty()).then_some(upper))
}
