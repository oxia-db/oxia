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

//! The status: its snapshot, and its changes, which are stored in groups.

use std::fmt::Debug;
use std::rc::Rc;

use oxia_async::{Promise, Resolver, promise};
use oxia_proto::io::oxia::proto::v1::ClusterStatus;
use tracing::{error, info};

use super::Metadata;
use super::instance_id::new_instance_id;
use crate::error::MetadataError;
use crate::{MetadataProvider, Version, Versioned};

#[cfg(test)]
#[path = "../test/metadata/status.rs"]
mod tests;

/// What a change did to what it got, with what it returns to its caller.
#[derive(Debug)]
pub enum Outcome<T> {
    /// It is to be stored.
    Changed(T),
    /// There is nothing to store. What the change did all the same is lost.
    Unchanged(T),
}

/// The status, and the changes that are being stored.
///
/// A store writes the whole document, and an election makes two changes, so the changes that come while a
/// store is under way go together in the next one.
#[derive(Debug, Default)]
pub(super) struct Status {
    /// As it is stored. None until it is loaded, and again after a store that failed.
    stored: Option<Versioned<Rc<ClusterStatus>>>,
    /// The changes of the store that is under way.
    storing: Option<Group>,
    /// The changes since, made on top of those.
    next: Option<Group>,
}

/// Changes that are stored together.
#[derive(Debug)]
struct Group {
    /// With all of them.
    status: Rc<ClusterStatus>,
    /// Those that wait for the store, one at least.
    waiting: Vec<Resolver<Result<(), MetadataError>>>,
}

impl Status {
    /// Makes `change` on the copy that the next store has, and returns what it returns, with the end of the
    /// last store that this relies on, if one is yet to end.
    ///
    /// `stored` is the status as it is stored.
    fn change<T>(
        &mut self,
        stored: Rc<ClusterStatus>,
        change: impl FnOnce(&mut ClusterStatus) -> Outcome<T>,
    ) -> (T, Option<Promise<Result<(), MetadataError>>>) {
        let has_next = self.next.is_some();
        let mut next = self.next.take().unwrap_or_else(|| Group {
            status: self
                .storing
                .as_ref()
                .map_or(stored, |group| Rc::clone(&group.status)),
            waiting: Vec::new(),
        });
        let (value, is_changed) = match change(Rc::make_mut(&mut next.status)) {
            Outcome::Changed(value) => (value, true),
            Outcome::Unchanged(value) => (value, false),
        };
        if has_next || is_changed {
            self.next = Some(next);
        }
        // Also a change that did nothing: it saw what the others did, which may never be stored
        (value, self.last_end())
    }

    /// The end of the last store that is known to come, if one is yet to end.
    fn last_end(&mut self) -> Option<Promise<Result<(), MetadataError>>> {
        let group = self.next.as_mut().or(self.storing.as_mut())?;
        let (resolver, end) = promise();
        group.waiting.push(resolver);
        Some(end)
    }

    /// Makes the next group the one that is being stored, unless one is already, and returns its status.
    fn start_store(&mut self) -> Option<Rc<ClusterStatus>> {
        if self.storing.is_some() {
            return None;
        }
        self.storing = self.next.take();
        self.storing.as_ref().map(|group| Rc::clone(&group.status))
    }

    /// Ends the store that is under way.
    fn end_store(&mut self, result: Result<Version, MetadataError>) {
        let Some(group) = self.storing.take() else {
            // coverage-ignore: the only one that ends a store is the task that has it
            return;
        };
        let (waiting, result) = match result {
            Ok(version) => {
                self.stored = Some(Versioned {
                    document: group.status,
                    version,
                });
                (group.waiting, Ok(()))
            }
            Err(error) => {
                // It may be stored all the same, so the next read loads it. The changes since were made on
                // top of what isn't there
                self.stored = None;
                let next = self.next.take().map(|group| group.waiting);
                let waiting = group.waiting.into_iter().chain(next.into_iter().flatten());
                (waiting.collect(), Err(error))
            }
        };
        for resolver in waiting {
            resolver.resolve(result.clone());
        }
    }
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
    /// is no configuration. The caller waits before it tries again.
    pub(super) async fn take_over_status(self: Rc<Self>) -> Result<(), MetadataError> {
        let _turn = self.status_turn.lock().await;
        // One of an earlier leadership of this coordinator, which could end after the load
        let end = self.status.borrow_mut().last_end();
        if let Some(end) = end {
            // Its changes hear of the error
            let _ = end.await;
        }
        let mut refused = None;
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
                // If it is the version of the last try, nobody has stored the status since, and the next one would be
                // refused too: such as for a `ConfigMap` that is there without its key, which can't be created
                Err(MetadataError::VersionOutdated(_)) if refused.as_ref() != Some(&version) => {
                    info!("The last leader stored the status meanwhile");
                    refused = Some(version);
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

    /// Makes `change` on the status, and returns what it returns once it is stored, with the changes that
    /// came while another store was under way. A caller that goes away doesn't stop it.
    ///
    /// The changes are made in the order in which they come, each on what the ones before it left. One that
    /// changes nothing leaves the status as it got it.
    ///
    /// # Errors
    ///
    /// Nothing is known to be stored: the coordinator doesn't lead, the status can't be loaded, or a store
    /// failed that had this change, or one before it.
    pub(super) async fn change_status<T>(
        self: &Rc<Self>,
        change: impl FnOnce(&mut ClusterStatus) -> Outcome<T>,
    ) -> Result<T, MetadataError> {
        let (value, end) = {
            let _turn = self.status_turn.lock().await;
            self.check_leadership()?;
            let stored = self.stored_status().await?;
            let mut status = self.status.borrow_mut();
            let (value, end) = status.change(stored.document, change);
            if let Some(group) = status.start_store() {
                let metadata = Rc::clone(self);
                self.tasks
                    .spawn(metadata.store_changes(group, stored.version));
            }
            (value, end)
        };
        if let Some(end) = end {
            end.await.unwrap_or(Err(MetadataError::Closed))?;
        }
        Ok(value)
    }

    /// Stores `status` in place of the one with `version`, then the changes that came meanwhile, until there
    /// are none.
    ///
    /// Someone else can have stored it since, such as a coordinator of Go that hasn't heard that it lost the
    /// leadership: it loads the status right before each store. What the cluster knows is wrong then, and it says
    /// so by the end of the [leadership](Self::leadership_lost), before anyone can change what is there now.
    async fn store_changes(self: Rc<Self>, mut status: Rc<ClusterStatus>, mut version: Version) {
        // Not the one that may come before the store of an earlier leadership ends
        let leadership = self.leadership.borrow().clone();
        loop {
            let result = match self.check_leadership() {
                Ok(()) => self.store(&*status, &version).await,
                Err(error) => Err(error),
            };
            if matches!(result, Err(MetadataError::VersionOutdated(_)))
                && !leadership.is_cancelled()
            {
                error!(
                    "Someone else stored the status while this coordinator leads: it takes it over again"
                );
                leadership.cancel();
            }
            if let Ok(stored) = &result {
                version = stored.clone();
            }
            let mut state = self.status.borrow_mut();
            state.end_store(result);
            match state.start_store() {
                Some(next) => status = next,
                None => return,
            }
        }
    }
}
