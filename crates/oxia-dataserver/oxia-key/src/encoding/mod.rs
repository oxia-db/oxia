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

//! What the bytes of a key are: in the store of a shard ([`compare`]), inside
//! another key ([`url`]), and in the hash that places it in a shard ([`hash`]);
//! and what a name, or a value of a sequence, can be ([`validation`]).

pub mod compare;
pub mod hash;
pub mod url;
pub mod validation;

pub use self::compare::INTERNAL_KEY_PREFIX;
