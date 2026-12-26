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

//! The keys of the entries of the secondary indexes.

use oxia_key::url::path_escape;
use oxia_proto::io::oxia::proto::v1::SecondaryIndexView;

/// The start of the keys of the entries of the secondary indexes.
pub(crate) const INDEX_KEY_PREFIX: &[u8] = b"__oxia/idx/";

/// The byte between the secondary key and the key of the record, in the key of
/// an entry.
pub(crate) const SEPARATOR: u8 = 0x01;

/// Writes into `out` the key of the entry that `index` gives the record at
/// `key`: the start of the keys of the entries, the name of the index, a '/',
/// the secondary key, then the separator and the key of the record, escaped.
pub(crate) fn index_key(key: &[u8], index: &SecondaryIndexView<'_>, out: &mut Vec<u8>) {
    out.clear();
    out.extend_from_slice(INDEX_KEY_PREFIX);
    out.extend_from_slice(index.index_name);
    out.push(b'/');
    out.extend_from_slice(index.secondary_key);
    out.push(SEPARATOR);
    path_escape(key, out);
}
