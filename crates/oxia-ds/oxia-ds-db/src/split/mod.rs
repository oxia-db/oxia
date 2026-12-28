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

//! What a split child holds of the data of its parent.
//!
//! It filters the snapshot of its parent, and the parent's entries, to its hash
//! range ([`filter`]), or holds all the records of its parent until the split
//! completes, with a deferred filter that its reads and its own writes apply,
//! and that it deletes the other records with, in steps ([`deferred_filter`]).
//! It delivers, of the notifications that it inherits, those of its side of the
//! split ([`notifications`]).

pub(crate) mod deferred_filter;
pub(crate) mod filter;
pub(crate) mod notifications;
mod split;

pub use self::split::SplitRange;
