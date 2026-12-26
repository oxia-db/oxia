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

//! What changes the whole data server, whose calls the coordinator makes: the
//! [`MANIFEST`](manifest) that a `Handshake` binds to an instance, the
//! [`Assignments`] that every data slot watches, and the table of the shards, which says
//! which data slot has each. [`Ctl`] owns them, and makes one change at a time.
//!
//! It knows nothing of the shards, of the slots' threads and of gRPC. The server
//! (`oxia-server`) runs it on a slot of its own, and passes the messages between it and
//! the data slots: [`ToCtl`] and [`ToData`].

mod assignments;
mod ctl;
pub mod error;
pub mod manifest;
mod messages;

pub use self::assignments::{Assignments, generate_assignments};
pub use self::ctl::Ctl;
pub use self::messages::{Found, StandaloneShards, ToCtl, ToData};

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
