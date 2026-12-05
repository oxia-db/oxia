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

//! The leader of a shard, as `oxiad/dataserver/controller/lead` is in Go: here
//! only the callback of the writes, [`WrapperUpdateCallback`], which keeps the
//! shadow keys of the sessions and the entries of the secondary indexes in
//! step with the records. The followers apply the writes with it too.
//!
//! Not ported yet: the leader controller, the session manager, and the reads
//! through the secondary indexes.

mod secondary_indexes;
mod session_manager;

pub use self::secondary_indexes::WrapperUpdateCallback;

#[cfg(test)]
mod tests;
