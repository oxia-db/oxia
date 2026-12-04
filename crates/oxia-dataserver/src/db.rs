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
//! It has the store so far, [`kvstore`]. Its tests hold roble to the databases
//! that the Go database writes, and to the batches that it commits, which this
//! module is to build from the log's entries.

pub mod kvstore;

#[cfg(test)]
mod tests;
