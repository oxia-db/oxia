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

//! A range scan through an index: the records of its entries in a range.

use oxia_proto::io::oxia::proto::v1::{GetResponse, RangeScanRequestView, Status};
use roble::Fs;

use super::list::IndexListIter;
use crate::{DbError, DbReader};

/// Scans the records whose entry in the index of `request` has a secondary
/// key in the range of the request, positioned on the first, as Go's
/// `newSecondaryIndexRangeScanIterator`.
pub(crate) async fn secondary_index_range_scan<F: Fs>(
    db: &DbReader<F>,
    request: &RangeScanRequestView<'_>,
) -> Result<IndexRangeScanIter<F>, DbError> {
    let list = IndexListIter::new(
        db,
        request.secondary_index_name.unwrap_or_default(),
        request.start_inclusive,
        request.end_exclusive,
        request.end_inclusive,
    )
    .await?;
    let mut it = IndexRangeScanIter {
        list,
        // Unset is true: the clients that don't know the field want them
        include_values: request.include_values.unwrap_or(true),
        record: GetResponse::default(),
    };
    it.read_record().await?;
    Ok(it)
}

/// The records of the entries of an index in the range of a range scan
/// through it, as they were when it was made, like the entries: a record
/// written or deleted since comes as it was, with its entry. It skips the
/// entries without a record, which the ends of the sessions left behind
/// without FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP. A method that moves it
/// returns whether it is on a record: it is on none past the end of the range,
/// and after an error.
#[derive(Debug)]
pub(crate) struct IndexRangeScanIter<F: Fs> {
    list: IndexListIter<F>,
    include_values: bool,
    /// The record of the entry it is on.
    record: GetResponse,
}

impl<F: Fs> IndexRangeScanIter<F> {
    /// Whether the entries of the end of its range are a part of it.
    pub(crate) fn is_end_inclusive(&self) -> bool {
        self.list.is_end_inclusive()
    }

    /// Whether it is on a record.
    pub(crate) fn is_valid(&self) -> bool {
        self.list.is_valid()
    }

    /// The record it is on, with its key and the secondary key of its entry:
    /// the records come in the order of their secondary keys, which the
    /// clients need to merge those of several shards in that order. Whoever
    /// swaps it for another has it without a copy: the next one writes every
    /// field, in the buffers that are there.
    pub(crate) fn record_mut(&mut self) -> &mut GetResponse {
        &mut self.record
    }

    /// Moves to the next record.
    pub(crate) async fn next(&mut self) -> Result<bool, DbError> {
        self.list.next().await?;
        self.read_record().await
    }

    /// Reads the record of the entry that the iterator is on, moving to the
    /// next entry while the record is not found, and returns whether it is on
    /// an entry.
    async fn read_record(&mut self) -> Result<bool, DbError> {
        while self.list.is_valid() {
            let list = &mut self.list;
            let (key, secondary_key) = (&list.primary_key, &list.secondary_key);
            list.it
                .record(key, secondary_key, self.include_values, &mut self.record)
                .await
                .inspect_err(|_| list.valid = false)?;
            if self.record.status.as_known() != Some(Status::KEY_NOT_FOUND) {
                return Ok(true);
            }
            self.list.next().await?;
        }
        Ok(false)
    }
}

#[cfg(test)]
#[path = "../test/sec_indexes/range_scan.rs"]
mod tests;
