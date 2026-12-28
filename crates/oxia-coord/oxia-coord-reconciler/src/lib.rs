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

//! The reconciler of the Oxia coordinator, as `oxiad/coordinator/reconciler` is in Go, beside its runtime: it
//! brings the [`Cluster`](oxia_coord_ctl::cluster::Cluster) in line with the configuration, as the coordinator starts
//! to lead, then on each change of the configuration.
//!
//! ```text
//! the configuration            reconcile_changes: data servers join and drain, namespaces come and go
//!   changed       ---------->  (`reconciler`, `data_servers`, `namespaces`)
//! ```
//!
//! What it adds or removes goes by the configuration that is stored, and waits while it can't be read: the last one
//! that could be read may be older than what the leader before this one went by. A namespace that it lacks may be
//! a new one, not a deleted one.

mod data_servers;
mod namespaces;
mod reconciler;

pub use self::reconciler::Reconciler;

#[cfg(test)]
#[path = "test/lib/mod.rs"]
mod tests;
