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

//! What the ctl slot is told ([`ToCtl`]), with a file for each message.

mod find_or_assign;
mod lead;
mod left;
mod message;

pub(crate) use self::find_or_assign::{FindOrAssign, Found};
pub use self::lead::Lead;
pub(crate) use self::left::Left;
pub use self::message::ToCtl;
