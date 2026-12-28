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
use oxia_proto::replication::Feature;
use roble::Fs;

use super::deferred_filter::DeferredSplitFilter;
use super::filter::{SplitFilter, filter_db_for_split};
use crate::db::Term;
use crate::{Db, DbError};

/// The hash range of a split child, whose member observes the parent for it, as the
/// streams of the parent say: the member keeps only its records of the parent's.
#[derive(Clone, Debug, PartialEq)]
pub struct SplitRange {
    /// The hash range of the child.
    pub hash_range: HashRange,
    /// The hash range of the parent, if the stream says it, which tells the child the
    /// notifications that it delivers.
    pub parent_hash_range: Option<HashRange>,
}

impl<F: Fs> Db<F> {
    /// Makes the database, which holds a snapshot of the parent, the one of the child of `range`,
    /// and flushes it: it keeps the records of the range. The child does it to a snapshot that is
    /// [open](crate::Factory::open_snapshot) beside its database, before that takes the place of it: so a member
    /// of the child never has the records of the other one for its own, wherever this stops. `timestamp` is in
    /// milliseconds since the epoch.
    ///
    /// If the term of the parent, which the snapshot records, pins `FEATURE_SPLIT_DEFERRED_FILTER`, it only
    /// records the filter: the child [deletes](crate::DatabaseReader::is_split_pending) the other records
    /// once the split completes, through its log, in steps. Otherwise it deletes them, and records
    /// the filter of the entries of the parent that the child still gets: the checksum no longer
    /// holds then, and starts over.
    ///
    /// # Errors
    ///
    /// Those of the store, and those of a record that is damaged. The snapshot is then of no use.
    pub async fn keep_range(&mut self, range: &SplitRange, timestamp: u64) -> Result<(), DbError> {
        let Term {
            number: parent_term,
            config,
        } = self.reader.inner.term.borrow().clone();
        let (min_hash, max_hash) = (range.hash_range.min, range.hash_range.max);
        let deferred = Some(Feature::FEATURE_SPLIT_DEFERRED_FILTER);
        if config.features.iter().any(|f| f.as_known() == deferred) {
            let filter = DeferredSplitFilter {
                min_hash,
                max_hash,
                parent_term,
                cursor: Vec::new(),
            };
            let parent_hash_range = range.parent_hash_range.as_ref();
            return self
                .set_deferred_split_filter(filter, parent_hash_range, timestamp)
                .await;
        }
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
