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

//! The status: its snapshot, and its take-over from the last leader.

use std::rc::Rc;

use oxia_proto::io::oxia::proto::v1::ClusterStatus;
use tracing::info;

use super::Metadata;
use super::instance_id::new_instance_id;
use crate::error::MetadataError;
use crate::{MetadataProvider, Version, Versioned};

#[cfg(test)]
#[path = "../test/metadata/status.rs"]
mod tests;

/// The status, as far as it is known.
#[derive(Debug, Default)]
pub(super) struct Status {
    /// As it is stored. None until it is loaded, and again after a store that failed.
    stored: Option<Versioned<Rc<ClusterStatus>>>,
}

impl<P: MetadataProvider> Metadata<P> {
    /// The status, as it is stored.
    ///
    /// # Errors
    ///
    /// There is no snapshot of it, and it can't be loaded.
    pub async fn status(&self) -> Result<Rc<ClusterStatus>, MetadataError> {
        if let Some(stored) = &self.status.borrow().stored {
            return Ok(Rc::clone(&stored.document));
        }
        let _turn = self.status_turn.lock().await;
        Ok(self.stored_status().await?.document)
    }

    /// Takes the status over from the last leader, before anything changes it: loads it, and stores it once, also as
    /// it is. A store of the last leader that is still on its way is for the version before this one, and fails from
    /// here on: it would leave a shard in a term that nobody goes on with.
    ///
    /// # Errors
    ///
    /// The coordinator doesn't lead any more, the status can't be loaded or stored, or it has namespaces while there
    /// is no configuration.
    pub(super) async fn take_over_status(self: Rc<Self>) -> Result<(), MetadataError> {
        let _turn = self.status_turn.lock().await;
        loop {
            self.status.borrow_mut().stored = None;
            let Versioned {
                document: mut status,
                version,
            } = self.stored_status().await?;
            // The status only gets a namespace from a configuration, so this one was deleted: an empty one
            // would drain every data server, and delete every namespace
            if self.config.borrow().version() == Some(Version::Missing)
                && !status.namespaces.is_empty()
            {
                return Err(MetadataError::ConfigurationMissing);
            }
            self.check_leadership()?;
            if status.instance_id.is_empty() {
                Rc::make_mut(&mut status).instance_id = new_instance_id();
            }
            let stored = self.store(&*status, &version).await;
            // Loaded again after an error, as it may be stored all the same
            let mut state = self.status.borrow_mut();
            state.stored = stored.as_ref().ok().map(|version| Versioned {
                document: status,
                version: version.clone(),
            });
            match stored {
                Err(MetadataError::VersionOutdated(_)) => {
                    info!("The last leader stored the status meanwhile");
                }
                stored => return stored.map(drop),
            }
        }
    }

    /// The status as it is stored, loaded if there is no snapshot of it, by whoever has its turn.
    async fn stored_status(&self) -> Result<Versioned<Rc<ClusterStatus>>, MetadataError> {
        if let Some(stored) = &self.status.borrow().stored {
            return Ok(stored.clone());
        }
        let loaded = self.load::<ClusterStatus>().await?;
        let stored = Versioned {
            document: Rc::new(loaded.document),
            version: loaded.version,
        };
        self.status.borrow_mut().stored = Some(stored.clone());
        Ok(stored)
    }
}
