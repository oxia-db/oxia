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

//! A shard's database, as `oxiad/dataserver/database` is in Go, on a roble
//! store where the Go server has Pebble (`docs/rust/2-architecture.md` §5).
//!
//! [`Db`] applies the requests of the log's entries, each in a batch of its
//! own: the batch that the Go database commits for it, byte for byte, which
//! the database's checksum chains to the ones before. Its tests hold roble to
//! the databases that the Go database writes, and to the batches it commits.
//!
//! A split child filters the snapshot of its parent, and the parent's entries,
//! to its hash range, or holds all the records of its parent until the split
//! completes, with a deferred filter that its reads and its own writes apply,
//! and that it deletes the other records with, in steps. It delivers, of the
//! notifications that it inherits, those of its side of the split (`split`).
//!
//! Each database runs the trimmer of its notifications from its open to its
//! close (`notifications::trimmer`).
//!
//! Not ported yet: the logs other than those of the operations that a write
//! applies, of a reader of the notifications that waits, and of a pass of the
//! trimmer that fails.

mod db;
mod error;
mod indexes;
pub mod kvstore;
mod notifications;
mod sequences;
mod sessions;
mod split;

pub use self::db::checkpoint::{Checkpoint, read_checkpoint};
pub use self::db::feature;
pub use self::db::term::{INVALID_TERM, TermConfig, TermOptions};
pub use self::db::{
    DELETE_RANGE_THRESHOLD, Db, INVALID_OFFSET, ListIter, ListPrefixIter, NoOpCallback, PrefixIter,
    RangeScanIter, Stats, UpdateCallback,
};
pub use self::db::{decode_entry, decode_record, push_hex16, set_not_found};
pub use self::error::{DbError, Rejection};
pub use self::indexes::keys as index_keys;
pub use self::notifications::{NotificationBatches, Notifications, NotificationsReader};
pub use self::sequences::waiters::SequenceWaiter;
pub use self::sessions::keys as session_keys;
pub use self::split::deferred_filter as split_deferred_filter;
pub use self::split::deferred_filter::{DeferredSplitFilter, KeptRecordsIter};
pub use self::split::filter::{SplitFilter, filter_db_for_split, filter_write_request_for_split};
pub use self::split::notifications as split_notifications;

// What the other modules use of `db`
use self::db::{
    CHECKSUM_KEY, COMMIT_OFFSET_KEY, FEATURE_FLAG_PREFIX, LAST_VERSION_ID_KEY, Scratch,
    put_internal, put_number, set_found,
};

// The tests of `db`, whose helpers the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::db::tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
