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

//! The database itself, as Go's `db.go`: the [`Db`], and its [`DbReader`]s.
//!
//! - The `Db` makes the changes. It [applies](crate::Database::apply) an entry of the log (`apply`)
//!   in the batch that the Go database commits for it (`process`), with what each operation writes
//!   (`operations`), and the internal keys that follow the records (`internal_keys`).
//! - A `DbReader` keeps the database open, and a [`WeakDbReader`] doesn't. It reads for the
//!   clients, which get the [`Gets`], the [`Keys`] or the [`Records`] that they ask for one at a
//!   time (`cursors`). A database that closes [ends](EndOnClose) the reads of those who may stop.
//! - The database keeps records for itself, such as its [features](feature) and its [`Term`].

mod apply;
mod cursors;
mod db;
pub mod feature;
mod inner;
mod internal_keys;
mod iter;
mod metrics;
mod operations;
mod process;
mod read;
mod reader;
mod records;
pub(crate) mod term;

pub use self::apply::{Applied, Rejection};
pub use self::cursors::{Gets, Keys, Records};
pub use self::db::Db;
pub(super) use self::db::Scratch;
pub(super) use self::inner::{
    CHECKSUM_KEY, COMMIT_OFFSET_KEY, FEATURE_FLAG_PREFIX, Inner, LAST_VERSION_ID_KEY,
};
pub use self::inner::{INVALID_OFFSET, Stats};
pub(super) use self::iter::PrefixIter;
pub(super) use self::reader::InProgress;
pub use self::reader::{DbReader, EndOnClose, WeakDbReader};
pub(super) use self::records::{
    PointReader, decode_entry, push_hex16, put_internal, put_number, read_number, set_found,
    set_not_found,
};
pub use self::term::{INVALID_TERM, NewTermConfig, Term, TermConfig};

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
#[path = "../test/db/mod.rs"]
pub mod tests;
