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

//! What the server does with a store that takes no change any more.

use std::path::Path;

/// What `change`, of the store in `dir`, returned.
///
/// # Panics
///
/// If the store takes no change any more until it opens again, as after a failure of its MANIFEST. It
/// then refuses every flush, and with it the writes once its memtables are full. Nothing opens it again
/// while the shard has its files open: the shard would say that it leads, and answer no write. So the
/// server ends, as Go's does, where Pebble calls `Fatalf`, and the store opens as the server starts again.
///
/// roble's error for it is [`Corrupt`](roble::Error::Corrupt), which it also has for a store whose own
/// metadata doesn't hang together. No write of a client gives it: a range that ends before it starts is
/// refused as it goes into the batch.
pub(super) fn changed<T>(dir: &Path, change: roble::Result<T>) -> roble::Result<T> {
    match change {
        Err(roble::Error::Corrupt(reason)) => {
            panic!("the store in {} has to open again: {reason}", dir.display())
        }
        change => change,
    }
}

#[cfg(test)]
#[path = "../test/kvstore/changes.rs"]
mod tests;
