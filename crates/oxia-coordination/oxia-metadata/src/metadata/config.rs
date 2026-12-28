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

//! The configuration: its snapshot, which follows what the operators do, and its changes.

use std::rc::Rc;

use oxia_async::{Publisher, Watch, watch};
use oxia_backoff::backoff::new_back_off;
use oxia_proto::io::oxia::proto::v1::ClusterConfiguration;
use tracing::warn;

use super::Metadata;
use crate::error::MetadataError;
use crate::{MetadataProvider, Version, Versioned};

#[cfg(test)]
#[path = "../test/metadata/config.rs"]
mod tests;

/// The configuration, as far as it is known.
#[derive(Debug)]
pub(super) struct Config {
    /// The last one that could be read. None until there is one.
    last: Option<Versioned<Rc<ClusterConfiguration>>>,
    /// Whether another one may be stored, by a store that failed.
    is_outdated: bool,
    changes: Publisher<Rc<ClusterConfiguration>>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            last: None,
            is_outdated: false,
            changes: watch().0,
        }
    }
}

impl Config {
    /// The version of the last configuration that could be read.
    pub(super) fn version(&self) -> Option<Version> {
        self.last.as_ref().map(|last| last.version.clone())
    }

    /// Makes `config` the last one, which those that watch it hear of if it is another one.
    fn replace(&mut self, config: Versioned<Rc<ClusterConfiguration>>) {
        self.is_outdated = false;
        if self.version().as_ref() != Some(&config.version) {
            self.changes.publish(Rc::clone(&config.document));
            self.last = Some(config);
        }
    }
}

impl<P: MetadataProvider> Metadata<P> {
    /// The configuration, or the last one that could be read if it can't be.
    ///
    /// # Errors
    ///
    /// None could be read yet.
    pub async fn config(&self) -> Result<Rc<ClusterConfiguration>, MetadataError> {
        let current = self.current_config();
        if let Some(current) = current {
            return Ok(current.document);
        }
        let _turn = self.config_turn.lock().await;
        match self.stored_config().await {
            Ok(stored) => Ok(stored.document),
            Err(error) => {
                let last = self.config.borrow().last.clone();
                let last = last.ok_or_else(|| error.clone())?;
                warn!(%error, "Failed to load the configuration, keeping the last one");
                Ok(last.document)
            }
        }
    }

    /// The configurations from here on, each time that it changes, by a change of this coordinator or by
    /// anyone else. The first one is the current one, once it is known.
    #[must_use]
    pub fn watch_config(&self) -> Watch<Rc<ClusterConfiguration>> {
        self.config.borrow().changes.watch()
    }

    /// The last configuration, unless another one may be stored.
    fn current_config(&self) -> Option<Versioned<Rc<ClusterConfiguration>>> {
        let config = self.config.borrow();
        config.last.clone().filter(|_| !config.is_outdated)
    }

    /// The configuration as it is stored, loaded unless it is known, by whoever has its turn.
    async fn stored_config(&self) -> Result<Versioned<Rc<ClusterConfiguration>>, MetadataError> {
        match self.current_config() {
            Some(current) => Ok(current),
            None => self.load_config().await,
        }
    }

    async fn load_config(&self) -> Result<Versioned<Rc<ClusterConfiguration>>, MetadataError> {
        let loaded = self.load::<ClusterConfiguration>().await?;
        let loaded = Versioned {
            document: Rc::new(loaded.document),
            version: loaded.version,
        };
        self.config.borrow_mut().replace(loaded.clone());
        Ok(loaded)
    }

    /// Loads the configuration again. If it can't be, the last one stays.
    pub(super) async fn reload_config(&self) -> Result<(), MetadataError> {
        let _turn = self.config_turn.lock().await;
        self.load_config().await.map(drop)
    }

    /// Loads the configuration each time that it may have changed, until the metadata closes. While it can't
    /// be loaded, it tries again, later and later, and at once after another change.
    pub(super) async fn follow_config(self: Rc<Self>) {
        let ctx = self.tasks.ctx();
        loop {
            tokio::select! {
                biased;
                () = ctx.cancelled() => return,
                () = self.provider.config_changed() => {}
            }
            for wait in new_back_off() {
                let Err(error) = self.reload_config().await else {
                    break;
                };
                warn!(%error, retry_after = ?wait, "Failed to load the configuration, keeping the last one");
                tokio::select! {
                    biased;
                    () = ctx.cancelled() => return,
                    () = self.provider.config_changed() => {}
                    () = oxia_rt::sleep(wait) => {}
                }
            }
        }
    }

    /// Makes `change` on the configuration, checks what it leaves, and stores it, as Go's `computeConfig`.
    /// The changes go one at a time, in the order in which they come. A caller that goes away doesn't stop
    /// it.
    ///
    /// # Errors
    ///
    /// The error of the change, or of the checks; or the coordinator doesn't lead, or the configuration
    /// can't be loaded or stored.
    pub(super) async fn change_config<T: 'static>(
        self: &Rc<Self>,
        change: impl FnOnce(&mut ClusterConfiguration) -> Result<T, MetadataError> + 'static,
    ) -> Result<T, MetadataError> {
        let metadata = Rc::clone(self);
        let changed = self.tasks.run(async move {
            let _turn = metadata.config_turn.lock().await;
            metadata.check_leadership()?;
            let stored = metadata.stored_config().await?;
            let mut config = (*stored.document).clone();
            let value = change(&mut config)?;
            config.validate()?;
            let result = metadata.store(&config, &stored.version).await;
            let mut state = metadata.config.borrow_mut();
            match result {
                Ok(version) => {
                    let document = Rc::new(config);
                    state.replace(Versioned { document, version });
                    Ok(value)
                }
                Err(error) => {
                    // It may be stored all the same
                    state.is_outdated = true;
                    Err(error)
                }
            }
        });
        changed.await.unwrap_or(Err(MetadataError::Closed))
    }
}
