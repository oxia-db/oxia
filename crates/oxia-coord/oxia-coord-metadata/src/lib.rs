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
//!
//! [`Metadata`] is what the coordinator uses. It reads and changes the documents through a
//! [`MetadataProvider`], which keeps them, and says which coordinator leads.

mod document;
pub mod error;
mod file;
/// Not in a simulated build, where nothing speaks HTTP to an API server.
#[cfg(not(compio_sim))]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        unused_imports,
        reason = "what uses it comes in the next patches"
    )
)]
mod kubernetes;
mod memory;
mod metadata;

pub use self::document::{Document, DocumentKind, Version, Versioned};
pub use self::file::{FileConfig, FileProvider};
pub use self::memory::{MemoryProvider, MemoryStore};
pub use self::metadata::{Metadata, Outcome};

use self::error::MetadataError;

/// Where the coordinator keeps its two documents, and how one of several coordinators leads.
///
/// A provider keeps no copy of what it loads: [`Metadata`] does. It is on the thread of the coordinator
/// that made it.
#[allow(
    async_fn_in_trait,
    reason = "a provider stays on the thread of its coordinator: its futures are not sent"
)]
pub trait MetadataProvider: 'static {
    /// The document that is stored now, with its version, or an empty one with
    /// [`Version::Missing`] if there is none yet.
    ///
    /// # Errors
    ///
    /// The document can't be read, or isn't one. Once this provider has loaded or stored the document, a
    /// missing one is an error too: it is being replaced, and an empty document would drain every
    /// data server and delete every namespace.
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError>;

    /// Stores `document` in place of the one with `version`, and returns its new version.
    ///
    /// # Errors
    ///
    /// [`MetadataError::VersionOutdated`] if someone else stored the document since. After any other
    /// error, the document may have been stored all the same: the caller loads it again.
    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError>;

    /// Waits until the configuration may have changed since the last call, whoever changed it.
    async fn config_changed(&self);

    /// Waits until this coordinator leads.
    ///
    /// # Errors
    ///
    /// It can't ever lead, such as with a name that is empty.
    async fn become_leader(&self) -> Result<(), MetadataError>;

    /// Waits until this coordinator, which leads, no longer does. It may lead again later, with another
    /// [`become_leader`](Self::become_leader).
    async fn leadership_lost(&self);

    /// The name of the coordinator that leads, as far as this one knows.
    fn leader(&self) -> Option<String>;

    /// Gives up the leadership, if it has it, and ends all that the provider runs.
    async fn close(&self);
}
