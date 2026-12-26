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

//! The secondary indexes, from `secondary_indexes.go`. Each index of a record
//! gives it an entry: an empty record, whose key holds the name of the index,
//! the secondary key and the key of the record. The writes keep the entries in
//! step with the records.

pub(crate) mod keys;
mod write;

pub(crate) use self::write::{
    EntriesUpdate, delete_entries, has_valid_names, update_entries, write_entries,
};
