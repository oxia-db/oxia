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

//! The provider itself.

use std::cell::RefCell;
use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use oxia_async::{CancellationToken, Tasks};
use oxia_file::watch_file;
use oxia_rt::sleep;
use roble::FileFs;
use tokio::sync::Notify;

use super::config::FileConfig;
use super::document_file::DocumentFile;
use crate::error::MetadataError;
use crate::{Document, DocumentKind, MetadataProvider, Version, Versioned};

#[cfg(test)]
#[path = "../test/file/file_provider.rs"]
mod tests;

/// How often a coordinator that waits for the leadership tries to take the lock, as Go's
/// `lockRetryDelay`.
const LOCK_RETRY_DELAY: Duration = Duration::from_millis(100);

/// Keeps the documents in two files, as Go's file `Provider`. The coordinator that has the lock on the file
/// of the status leads, until it closes, or its process ends: it never loses the lock.
///
/// Nobody else may remove the file of the status, or put another one in its place, while a coordinator leads:
/// the next one would lock the other file, as in Go.
#[derive(Debug)]
pub struct FileProvider {
    configuration: DocumentFile<FileFs>,
    status: DocumentFile<FileFs>,
    /// Notified once the configuration may have changed.
    config_changed: Rc<Notify>,
    /// The name of this coordinator.
    name: String,
    /// The file of the status, locked, while this coordinator leads. Its close gives the lock back.
    lock: RefCell<Option<File>>,
    /// The watch of the configuration.
    tasks: Tasks,
}

impl FileProvider {
    /// The provider of the coordinator `name`, on the thread that calls it. It makes the directories of the
    /// files, and watches the configuration from now on.
    ///
    /// # Errors
    ///
    /// A directory can't be made.
    pub fn try_new(
        ctx: CancellationToken,
        config: &FileConfig,
        name: &str,
    ) -> Result<Self, MetadataError> {
        // A name alone has no directory, which a store syncs
        let directory = Path::new(".").join(&config.directory);
        let status_path = directory.join(&config.status_name);
        let config_path = directory.join(&config.config_name);
        for directory in [&status_path, &config_path]
            .into_iter()
            .flat_map(|p| p.parent())
        {
            fs::create_dir_all(directory).map_err(|error| {
                MetadataError::ProviderFailed(format!("{}: {error}", directory.display()))
            })?;
        }

        let (tasks, config_changed) = (Tasks::new(ctx), Rc::new(Notify::new()));
        let (ctx, watched) = (tasks.ctx().clone(), config_path.clone());
        let changed = Rc::clone(&config_changed);
        tasks.spawn(async move { watch_file(ctx, &watched, || changed.notify_one()).await });
        Ok(FileProvider {
            configuration: DocumentFile::new(FileFs, config_path),
            status: DocumentFile::new(FileFs, status_path),
            config_changed,
            name: name.to_owned(),
            lock: RefCell::new(None),
            tasks,
        })
    }

    fn file(&self, kind: DocumentKind) -> &DocumentFile<FileFs> {
        match kind {
            DocumentKind::Configuration => &self.configuration,
            DocumentKind::Status => &self.status,
        }
    }

    fn is_leader(&self) -> bool {
        self.lock.borrow().is_some()
    }
}

impl MetadataProvider for FileProvider {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        let file = self.file(D::KIND);
        if self.is_leader() {
            file.recover().await?;
        }
        file.load().await
    }

    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        self.file(D::KIND).store(document, version).await
    }

    async fn config_changed(&self) {
        self.config_changed.notified().await;
    }

    async fn become_leader(&self) -> Result<(), MetadataError> {
        let ctx = self.tasks.ctx();
        while !ctx.is_cancelled() {
            if self.is_leader() {
                return Ok(());
            }
            // At each try, as Go: the path may lead to another file by now
            let path = self.status.path();
            let file = File::options()
                .write(true)
                .create(true)
                .truncate(false)
                .open(path);
            let locked = file.and_then(|file| {
                // An exclusive `flock`, as Go's
                file.try_lock()?;
                Ok(file)
            });
            match locked {
                Ok(file) => {
                    self.lock.replace(Some(file));
                    return Ok(());
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => {
                    return Err(MetadataError::ProviderFailed(format!(
                        "failed to acquire lock on {}: {error}",
                        path.display()
                    )));
                }
            }
            ctx.run_until_cancelled(sleep(LOCK_RETRY_DELAY)).await;
        }
        Err(MetadataError::Closed)
    }

    async fn leadership_lost(&self) {
        if self.is_leader() {
            self.tasks.ctx().cancelled().await;
        }
    }

    /// The name of this coordinator, if it leads: the lock doesn't say who has it.
    fn leader(&self) -> Option<String> {
        self.is_leader().then(|| self.name.clone())
    }

    async fn close(&self) {
        self.tasks.close().await;
        self.lock.take();
    }
}
