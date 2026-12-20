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

use oxia_common::compare::{Encoder, PrefixRanges};
use roble::{FileFs, Fs, Scan};

use super::kv::IteratorOpts;
#[cfg(doc)]
use super::kv::Kv;
use crate::db::DbError;
use crate::db::kvstore::Comparison;

/// Jumps over the internal keys when a scan that leaves them out lands on
/// one: one seek, rather than a step through every one of them. Only with the
/// natural encoding, where a regular key can sort after them: with the
/// hierarchical one, the scan's upper bound leaves them out.
#[derive(Clone, Copy, Debug)]
struct InternalKeySkipper(Option<(&'static [u8], &'static [u8])>);

impl InternalKeySkipper {
    fn new(encoder: Encoder, opts: IteratorOpts) -> Self {
        match encoder.internal_key_range() {
            (start, Some(end)) if !opts.include_internal_keys => Self(Some((start, end))),
            _ => Self(None),
        }
    }

    /// Moves the scan forward past the internal keys, if it is on one.
    async fn forward<F: Fs>(self, scan: &mut Scan<F>) -> roble::Result<()> {
        if let Some((start, end)) = self.0
            && scan.is_valid()
            && start <= scan.key()
            && scan.key() < end
        {
            scan.seek_ge(end).await?;
        }
        Ok(())
    }

    /// Moves the scan back before the internal keys, if it is on one.
    async fn backward<F: Fs>(self, scan: &mut Scan<F>) -> roble::Result<()> {
        if let Some((start, end)) = self.0
            && scan.is_valid()
            && start <= scan.key()
            && scan.key() < end
        {
            scan.seek_lt(start).await?;
        }
        Ok(())
    }
}

/// The keys of a range of a store or of a batch, with their values. A method
/// that moves it returns whether it is on a key: it is on none past either end
/// of the range, and after an error.
#[derive(Debug)]
pub struct KeyIter<F: Fs = FileFs> {
    pub(super) scan: Scan<F>,
    encoder: Encoder,
    skipper: InternalKeySkipper,
    /// The key it is on, decoded.
    key: Vec<u8>,
    /// The key of a seek, encoded, or else the key it is on, decoded.
    buf: Vec<u8>,
}

impl<F: Fs> KeyIter<F> {
    pub(super) fn new(scan: Scan<F>, encoder: Encoder, opts: IteratorOpts) -> Self {
        KeyIter {
            scan,
            encoder,
            skipper: InternalKeySkipper::new(encoder, opts),
            key: Vec::new(),
            buf: Vec::new(),
        }
    }

    /// Whether it is on a key.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.scan.is_valid()
    }

    /// The key it is on.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Its value.
    ///
    /// # Panics
    ///
    /// If the iterator is on no key.
    #[must_use]
    pub fn value(&self) -> &[u8] {
        self.scan.value()
    }

    /// Moves to the next key.
    pub async fn next(&mut self) -> Result<bool, DbError> {
        self.scan.next().await?;
        self.skipper.forward(&mut self.scan).await?;
        Ok(self.settle())
    }

    /// Moves to the previous key.
    pub async fn prev(&mut self) -> Result<bool, DbError> {
        self.scan.prev().await?;
        self.skipper.backward(&mut self.scan).await?;
        Ok(self.settle())
    }

    /// Moves to the first key at or after `key`.
    pub async fn seek_ge(&mut self, key: &[u8]) -> Result<bool, DbError> {
        let encoded = self.encoder.encode(key, &mut self.buf);
        self.scan.seek_ge(encoded).await?;
        self.skipper.forward(&mut self.scan).await?;
        Ok(self.settle())
    }

    /// Moves to the last key before `key`.
    pub async fn seek_lt(&mut self, key: &[u8]) -> Result<bool, DbError> {
        let encoded = self.encoder.encode(key, &mut self.buf);
        self.scan.seek_lt(encoded).await?;
        self.skipper.backward(&mut self.scan).await?;
        Ok(self.settle())
    }

    pub(super) async fn first(&mut self) -> Result<bool, DbError> {
        self.scan.first().await?;
        self.skipper.forward(&mut self.scan).await?;
        Ok(self.settle())
    }

    pub(super) async fn last(&mut self) -> Result<bool, DbError> {
        self.scan.last().await?;
        self.skipper.backward(&mut self.scan).await?;
        Ok(self.settle())
    }

    /// Decodes the key it landed on, and returns whether there is one.
    fn settle(&mut self) -> bool {
        self.key.clear();
        if !self.scan.is_valid() {
            return false;
        }
        let key = self.encoder.decode(self.scan.key(), &mut self.buf);
        self.key.extend_from_slice(key);
        true
    }
}

/// The keys of a store that start with a prefix, from [`Kv::key_prefix_iterator`].
/// The hierarchical encoding sorts them in one range for each level, with
/// other keys in between: the iterator seeks from one range to the next.
#[derive(Debug)]
pub struct PrefixIter<F: Fs = FileFs> {
    /// The store as it was when the iterator was made, which the scan and the
    /// lookups read.
    pub(super) snapshot: roble::Snapshot<F>,
    pub(super) scan: Scan<F>,
    pub(super) encoder: Encoder,
    pub(super) ranges: PrefixRanges,
    /// The key it is on, decoded.
    pub(super) key: Vec<u8>,
    /// The key of a seek or of a lookup, encoded, or the start of a range, or
    /// else the key it is on, decoded.
    pub(super) buf: Vec<u8>,
    /// What the last lookup found, in buffers that it keeps from one lookup to
    /// the next.
    pub(super) found: roble::GetBuf,
}

impl<F: Fs> PrefixIter<F> {
    /// Whether it is on a key.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.scan.is_valid()
    }

    /// The key it is on.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Moves to the next key with the prefix.
    pub async fn next(&mut self) -> Result<bool, DbError> {
        self.scan.next().await?;
        self.forward().await
    }

    /// Moves to the previous key with the prefix.
    pub async fn prev(&mut self) -> Result<bool, DbError> {
        self.scan.prev().await?;
        self.backward().await
    }

    /// Moves to the first key with the prefix at or after `key`.
    pub async fn seek_ge(&mut self, key: &[u8]) -> Result<bool, DbError> {
        let encoded = self.encoder.encode(key, &mut self.buf);
        self.scan.seek_ge(encoded).await?;
        self.forward().await
    }

    /// Moves to the last key with the prefix before `key`.
    pub async fn seek_lt(&mut self, key: &[u8]) -> Result<bool, DbError> {
        let encoded = self.encoder.encode(key, &mut self.buf);
        self.scan.seek_lt(encoded).await?;
        self.backward().await
    }

    /// The value of `key`, wherever it sorts, as the store held it when the
    /// iterator was made, or `None` if it held none. The iterator stays where
    /// it is. Once the buffers of the lookups have grown and the blocks they
    /// read are in the cache, a lookup allocates nothing (D39).
    pub async fn lookup(&mut self, key: &[u8]) -> Result<Option<&[u8]>, DbError> {
        let encoded = self.encoder.encode(key, &mut self.buf);
        let found = self
            .snapshot
            .get_into(encoded, Comparison::Equal, &mut self.found)
            .await?;
        Ok(found.then(|| self.found.value()))
    }

    /// Moves the scan from a key between two ranges to the start of the next
    /// one, which there is: the scan ends where the last range does.
    async fn forward(&mut self) -> Result<bool, DbError> {
        while self.scan.is_valid() && !self.ranges.contains(self.scan.key()) {
            let start = self
                .ranges
                .next_start(self.scan.key(), &mut self.buf)
                .expect("a key of the scan in no range has one after it");
            self.scan.seek_ge(start).await?;
        }
        Ok(self.settle())
    }

    /// Moves the scan from a key between two ranges to the end of the
    /// previous one, which there is: the scan starts where the first range
    /// does.
    async fn backward(&mut self) -> Result<bool, DbError> {
        while self.scan.is_valid() && !self.ranges.contains(self.scan.key()) {
            let end = self
                .ranges
                .prev_end(self.scan.key(), &mut self.buf)
                .expect("a key of the scan in no range has one before it");
            self.scan.seek_lt(end).await?;
        }
        Ok(self.settle())
    }

    /// Decodes the key it landed on, and returns whether there is one.
    fn settle(&mut self) -> bool {
        self.key.clear();
        if !self.scan.is_valid() {
            return false;
        }
        let key = self.encoder.decode(self.scan.key(), &mut self.buf);
        self.key.extend_from_slice(key);
        true
    }
}
