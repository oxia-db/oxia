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
    /// Whether it is the one that is stored.
    state: State,
    changes: Publisher<Rc<ClusterConfiguration>>,
}

/// What is stored, beside the last configuration that could be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// That one, as far as this coordinator has heard.
    Current,
    /// That one, or another one that a failed store has left: the next read loads it.
    Unknown,
    /// Another one, perhaps, which can't be loaded. Not every read tries again, only those that need it.
    Unreadable,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            last: None,
            state: State::Unknown,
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
        self.state = State::Current;
        if self.version().as_ref() != Some(&config.version) {
            self.changes.publish(Rc::clone(&config.document));
            self.last = Some(config);
        }
    }
}

impl<P: MetadataProvider> Metadata<P> {
    /// The configuration, or the last one that could be read if it can't be. That one may be older than the
    /// one that the leader before this coordinator went by, and lack a namespace or a data server that was
    /// added since: what adds or removes them needs [`current_config`](Self::current_config).
    ///
    /// # Errors
    ///
    /// None could be read yet.
    pub async fn config(&self) -> Result<Rc<ClusterConfiguration>, MetadataError> {
        if let Some(last) = self.last_config() {
            return Ok(last);
        }
        let _turn = self.config_turn.lock().await;
        // Another read may have loaded it meanwhile, or failed to
        if let Some(last) = self.last_config() {
            return Ok(last);
        }
        match self.load_config().await {
            Ok(loaded) => Ok(loaded.document),
            Err(error) => {
                let last = self.last_config().ok_or_else(|| error.clone())?;
                warn!(%error, "Failed to load the configuration, keeping the last one");
                Ok(last)
            }
        }
    }

    /// The configuration as it is stored, never an older one.
    ///
    /// # Errors
    ///
    /// It can't be read.
    pub async fn current_config(&self) -> Result<Rc<ClusterConfiguration>, MetadataError> {
        let _turn = self.config_turn.lock().await;
        Ok(self.stored_config().await?.document)
    }

    /// Whether [`config`](Self::config) is the one that is stored, and not an older one because that one can't
    /// be read: an older one has nothing to correct.
    #[must_use]
    pub fn is_config_current(&self) -> bool {
        self.config.borrow().state == State::Current
    }

    /// The configurations from here on, each time that it changes, by a change of this coordinator or by
    /// anyone else. The first one is the current one, once it is known.
    #[must_use]
    pub fn watch_config(&self) -> Watch<Rc<ClusterConfiguration>> {
        self.config.borrow().changes.watch()
    }

    /// The last configuration, unless a load may bring another one.
    fn last_config(&self) -> Option<Rc<ClusterConfiguration>> {
        let config = self.config.borrow();
        let last = config
            .last
            .as_ref()
            .filter(|_| config.state != State::Unknown);
        last.map(|last| Rc::clone(&last.document))
    }

    /// The configuration as it is stored, loaded unless it is known, by whoever has its turn.
    async fn stored_config(&self) -> Result<Versioned<Rc<ClusterConfiguration>>, MetadataError> {
        {
            let config = self.config.borrow();
            if let Some(last) = &config.last
                && config.state == State::Current
            {
                return Ok(last.clone());
            }
        }
        self.load_config().await
    }

    async fn load_config(&self) -> Result<Versioned<Rc<ClusterConfiguration>>, MetadataError> {
        let loaded = match self.load::<ClusterConfiguration>().await {
            Ok(loaded) => loaded,
            Err(error) => {
                self.config.borrow_mut().state = State::Unreadable;
                return Err(error);
            }
        };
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
                    state.state = State::Unknown;
                    Err(error)
                }
            }
        });
        changed.await.unwrap_or(Err(MetadataError::Closed))
    }
}
