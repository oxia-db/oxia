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

//! The watch of a file, from Go's `watch.go`.

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use notify::{Config, Event, EventKindMask, RecommendedWatcher, RecursiveMode, Watcher as _};
use oxia_async::CancellationToken;
use oxia_rt::timeout;
use tokio::sync::mpsc::{Receiver, Sender, channel};

use crate::error::WatchError;

#[cfg(test)]
#[path = "test/watch.rs"]
mod tests;

/// How long the events of a file must stop for a change to be told: one save gives several, and
/// the file may be empty, or half-written, between two of them.
const QUIET: Duration = Duration::from_millis(100);

/// The changes of a file, which [`watch_file`] watches. Dropped, it ends the watch.
#[derive(Debug)]
pub struct FileChanges {
    ctx: CancellationToken,
    /// An event of the file, whatever their number since the last one was taken. Closed once the
    /// watch has failed.
    events: Receiver<()>,
    _watcher: RecommendedWatcher,
}

/// Watches the file at `path`, which may not exist yet, until `ctx` is cancelled, as Go's
/// `WatchFile`.
///
/// It is the directory of the file that is watched, for the file to be replaced, or removed and
/// made again. If the path is a symbolic link, what it leads to counts too, as in viper: the files
/// of a Kubernetes `ConfigMap` change by a link of their directory, `..data`, which all of them go
/// through. What changes in place in the directory that a link leads to is not seen, nor is, on a
/// network file system, what another machine changes.
///
/// # Errors
///
/// If the directory of the file can't be watched, as when there is none, or when the system
/// gives no more watches.
pub fn watch_file(ctx: CancellationToken, path: &Path) -> Result<FileChanges, WatchError> {
    let watch_error = |source| WatchError {
        path: path.to_owned(),
        source,
    };
    let (sender, events) = channel(1);
    // The first change, of what came before the watch
    let _ = sender.try_send(());
    let mut filter = EventFilter::new(path, sender);
    // Not the reads of the file, which would tell of a change at each one
    let config = Config::default().with_event_kinds(EventKindMask::CORE);
    let mut watcher =
        RecommendedWatcher::new(move |event| filter.handle(event), config).map_err(watch_error)?;
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let watched = watcher.watch(dir, RecursiveMode::NonRecursive);
    watched.map_err(watch_error)?;
    Ok(FileChanges {
        ctx,
        events,
        _watcher: watcher,
    })
}

impl FileChanges {
    /// Waits until the file has changed since the last call, and has stopped changing for a short
    /// while. The changes that come together are one. Its content may be the same, and the file may
    /// be gone.
    ///
    /// The first call doesn't wait for a change, only for the file to have stopped changing: a
    /// caller that read the file before the watch began looks then whether it changed meanwhile.
    ///
    /// Returns None once the context is cancelled, or once the watch has failed, which is logged.
    pub async fn next(&mut self) -> Option<()> {
        let events = &mut self.events;
        let changed = self.ctx.run_until_cancelled(async {
            events.recv().await?;
            while let Ok(Some(())) = timeout(QUIET, events.recv()).await {}
            Some(())
        });
        changed.await.flatten()
    }
}

/// What keeps the events of a directory that are of a file, on the thread of the watcher.
struct EventFilter {
    path: PathBuf,
    name: Option<OsString>,
    /// The path that the file has once its links are followed, if there is one.
    target: Option<PathBuf>,
    /// None once the watch has failed.
    events: Option<Sender<()>>,
}

impl EventFilter {
    fn new(path: &Path, events: Sender<()>) -> Self {
        EventFilter {
            path: path.to_owned(),
            name: path.file_name().map(OsString::from),
            target: fs::canonicalize(path).ok(),
            events: Some(events),
        }
    }

    fn handle(&mut self, event: notify::Result<Event>) {
        let Some(events) = &self.events else {
            return;
        };
        let event = match event {
            Ok(event) => event,
            Err(error) => {
                tracing::warn!(path = %self.path.display(), %error, "File watch failed");
                self.events = None;
                return;
            }
        };
        let target = fs::canonicalize(&self.path).ok();
        let is_named = |path: &PathBuf| path.file_name() == self.name.as_deref();
        // `need_rescan`: the system dropped events, maybe the file's
        if event.need_rescan() || event.paths.iter().any(is_named) || target != self.target {
            // Full, it tells of a change already
            let _ = events.try_send(());
        }
        self.target = target;
    }
}
