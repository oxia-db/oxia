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

//! How the database of a split child starts, from a snapshot of its parent.

use oxia_proto::io::oxia::proto::v1::HashRange;
use roble::Fs;

use super::filter::{SplitFilter, filter_db_for_split};
use crate::{Db, DbError};

/// The hash range of a split child, whose member observes the parent for it, as the
/// streams of the parent say: the member keeps only its records of the parent's.
#[derive(Clone, Debug, PartialEq)]
pub struct SplitRange {
    /// The hash range of the child.
    pub hash_range: HashRange,
}

impl<F: Fs> Db<F> {
    /// Makes the database, which holds a snapshot of the parent, the one of the child of `range`,
    /// and flushes it: see [`Factory::split_snapshot`](crate::Factory::split_snapshot).
    ///
    /// It deletes the other records, and records the filter of the entries of the parent that the
    /// child still gets: the checksum no longer holds then, and starts over.
    pub(crate) async fn keep_range(
        &mut self,
        range: &SplitRange,
        timestamp: u64,
    ) -> Result<(), DbError> {
        let parent_term = self.reader.inner.term.borrow().number;
        let (min_hash, max_hash) = (range.hash_range.min, range.hash_range.max);
        filter_db_for_split(&self.reader.inner.kv, &range.hash_range).await?;
        self.reset_checksum();
        let filter = SplitFilter {
            min_hash,
            max_hash,
            parent_term,
        };
        self.set_split_filter(filter, timestamp).await
    }
}

#[cfg(test)]
#[path = "../test/split/split.rs"]
mod tests;
