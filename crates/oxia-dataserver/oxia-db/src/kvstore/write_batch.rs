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

use oxia_key::compare::Encoder;
use roble::{Fs, IndexedBatch};

use super::kv::Kv;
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
    /// The key of a write or of a read, encoded.
    pub(super) key: Vec<u8>,
}

impl<F: Fs> WriteBatch<'_, F> {
    /// Puts `value` in `key`.
    pub(crate) fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        Ok(self.batch.put(key, value)?)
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
        Ok(self.batch.put_with(key, len, fill)?)
    }

    /// Deletes `key`.
    pub(crate) fn delete(&mut self, key: &[u8]) -> Result<(), DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        Ok(self.batch.delete(key)?)
    }

    /// The value of `key`, with the writes of the batch applied, or `None` if
    /// it has none.
    pub(crate) async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        match self.batch.get(key, Comparison::Equal).await {
            Ok(found) => Ok(found.map(|found| found.value)),
            Err(error) => {
                self.kv.read_errors.inc();
                Err(error.into())
            }
        }
    }

    /// How many writes it holds.
    pub(crate) fn count(&self) -> u32 {
        self.batch.count()
    }

    /// The size of the writes it holds, in bytes.
    pub(crate) fn size(&self) -> usize {
        self.batch.len()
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
}
