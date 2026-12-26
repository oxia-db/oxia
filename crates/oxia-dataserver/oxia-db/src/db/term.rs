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

//! The term of the shard, which the database keeps with its options, as
//! `UpdateTerm` and `ReadTerm` do in Go's `db.go`.

use buffa::EnumValue;
use oxia_key::compare::Encoder;
use oxia_proto::replication::Feature;
use roble::Fs;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::inner::{Inner, Scratch};
use super::records::{PointReader, decode_entry, put_internal, put_number, read_number};
use crate::DbError;
use crate::kvstore::{GetBuf, Kv};

/// The term of a database that never recorded one, as Go's `wal.InvalidTerm`.
pub const INVALID_TERM: i64 = -1;

/// The key of the term, in ASCII.
pub(crate) const TERM_KEY: &[u8] = b"__oxia/term";

/// The key of the options of the term, in JSON.
pub(crate) const TERM_OPTIONS_KEY: &[u8] = b"__oxia/term-options";

/// A term of the shard, with its options.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Term {
    /// Its number, or [`INVALID_TERM`] for the term of a database that never recorded one, whose
    /// options are the default ones.
    pub number: i64,
    /// Its options.
    pub options: TermOptions,
}

impl Default for Term {
    fn default() -> Self {
        Term {
            number: INVALID_TERM,
            options: TermOptions::default(),
        }
    }
}

/// What the coordinator sets for a new term of the shard, beyond its number:
/// the options of a `NewTerm` call.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TermConfig {
    /// Whether the writes of the term record notifications.
    pub notifications_enabled: bool,
    /// The key sorting of the shard's namespace, which its database takes, or
    /// none to keep the database's own.
    pub key_sorting: Option<Encoder>,
    /// The features negotiated for the term, in the order of the call. Those
    /// that this binary doesn't know are kept.
    pub features: Vec<EnumValue<Feature>>,
}

/// The options of a term, as Go's `TermOptions`, which the database keeps with
/// the term.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TermOptions {
    /// Whether the writes of the term record notifications.
    pub notifications_enabled: bool,
    /// The number of the key sorting of the shard's namespace, as the
    /// coordinator's enum numbers it. [`TermOptions::of_new_term`] leaves it
    /// out, as Go's `ToDbOption` does: the database records 0, unknown.
    pub key_sorting: i32,
    /// The features negotiated for the term, which its entries are applied
    /// with, in the order of their numbers. Those that this binary doesn't
    /// know are kept, as Go keeps them.
    pub features: Vec<EnumValue<Feature>>,
}

impl TermOptions {
    /// The options of a new term, from the configuration of its call, if it
    /// has one, as Go's `ToDbOption`: without it, the notifications are
    /// enabled. The features are sorted by number, and the key sorting is left
    /// out.
    pub fn of_new_term(options: Option<&TermConfig>) -> Self {
        let Some(options) = options else {
            return TermOptions {
                notifications_enabled: true,
                ..TermOptions::default()
            };
        };
        let mut features = options.features.clone();
        features.sort_by_key(EnumValue::to_i32);
        TermOptions {
            notifications_enabled: options.notifications_enabled,
            features,
            ..TermOptions::default()
        }
    }

    /// The options in the JSON that Go's `encoding/json` writes for them.
    fn to_json(&self) -> Vec<u8> {
        let json = Json {
            notifications_enabled: self.notifications_enabled,
            key_sorting: self.key_sorting,
            features: (!self.features.is_empty())
                .then(|| self.features.iter().map(EnumValue::to_i32).collect()),
        };
        serde_json::to_vec(&json).expect("a bool and integers serialize")
    }

    /// The options in `json`, from what any release wrote: a field that is
    /// missing takes its default, as do the features when `null`, and all of
    /// them in a `null` document, as Go reads them.
    fn from_json(json: &[u8]) -> Result<Self, serde_json::Error> {
        // Read as an object first: serde would also take the fields from an
        // array, in their order, which Go refuses
        let json = match serde_json::from_slice::<Option<Map<String, Value>>>(json)? {
            Some(object) => serde_json::from_value(Value::Object(object))?,
            None => Json::default(),
        };
        Ok(TermOptions {
            notifications_enabled: json.notifications_enabled,
            key_sorting: json.key_sorting,
            features: json
                .features
                .unwrap_or_default()
                .into_iter()
                .map(EnumValue::from)
                .collect(),
        })
    }
}

/// The options as Go's `encoding/json` writes a `TermOptions`: its fields, by
/// their names and in their order, with the enums as their numbers, and `null`
/// for no features.
#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Json {
    notifications_enabled: bool,
    key_sorting: i32,
    features: Option<Vec<i32>>,
}

impl<F: Fs> Inner<F> {
    /// The term that the database recorded, with its options.
    pub(crate) async fn term(&self) -> Result<Term, DbError> {
        read_term(&self.kv, &mut GetBuf::new()).await
    }

    /// Records `term`, with its `options`, created at `timestamp`, and flushes
    /// the store: a new term isn't an entry of the log, which would apply it
    /// again after a crash. The notifications are enabled as it says from then on.
    ///
    /// After an error, the term may be recorded, with its options, or not, and
    /// durably or not. The store may also record nothing more until the
    /// database opens again: a store whose MANIFEST failed refuses the next
    /// commits, where Go panics.
    pub(super) async fn record_term(
        &self,
        term: i64,
        options: &TermOptions,
        timestamp: u64,
        scratch: &mut Scratch,
    ) -> Result<(), DbError> {
        let recorded = read_number(&self.kv, TERM_KEY, &mut GetBuf::new()).await?;
        if let Some(recorded) = recorded.filter(|&recorded| term < recorded) {
            return Err(DbError::InvalidTerm { term, recorded });
        }
        let sizes = &mut scratch.sizes;
        let mut batch = self.kv.write_batch();
        put_number(&mut batch, sizes, TERM_KEY, term, timestamp)?;
        let json = options.to_json();
        put_internal(&mut batch, sizes, TERM_OPTIONS_KEY, &json, timestamp)?;
        batch.commit().await?;
        self.kv.flush().await?;
        self.notifications_tracker
            .set_enabled(options.notifications_enabled);
        Ok(())
    }
}

/// The term that `kv` holds, with its options. A term recorded without options,
/// as the releases before them left it, has the default ones.
pub(super) async fn read_term<F: Fs>(kv: &Kv<F>, buf: &mut GetBuf) -> Result<Term, DbError> {
    let Some(number) = read_number(kv, TERM_KEY, buf).await? else {
        return Ok(Term::default());
    };
    let mut options = TermOptions::default();
    if kv.get_equal(TERM_OPTIONS_KEY, buf).await? {
        let entry = decode_entry(TERM_OPTIONS_KEY, buf.value())?;
        options = TermOptions::from_json(entry.value).map_err(DbError::InvalidTermOptions)?;
    }
    Ok(Term { number, options })
}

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
#[path = "../test/db/term.rs"]
pub mod tests;
