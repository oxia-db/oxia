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

//! The two documents of the coordinator, and where it keeps them, as `oxiad/coordinator/metadata` is in
//! Go: the cluster configuration, which the operators maintain, and the cluster status, which only the
//! coordinator that leads writes.

mod document;
pub mod error;
mod file;
/// Not in a simulated build, where nothing speaks HTTP to an API server.
#[cfg(not(compio_sim))]
mod kubernetes;
mod memory;
mod metadata;

pub use self::document::{Document, DocumentKind};
