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

#[cfg(test)]
#[path = "test/watch.rs"]
mod tests;

/// How long the events of a file must stop for a change to be told: one save gives several, and
/// the file may be empty, or half-written, between two of them.
const QUIET: Duration = Duration::from_millis(100);

/// Watches the file at `path`, which may not exist yet, until `ctx` is cancelled, as Go's
/// `WatchFile`, and calls `on_change` once its content has changed, and has stopped changing for a
/// short while. The changes that come together are one, a save that leaves the content as it was is
/// none, and a file that goes is one.
///
/// The first call comes at once, without a change: the file may have changed since the caller read
/// it, before the watch began. So `on_change` has nothing to do when it reads what it knows. If the
/// file changes again while it reads, it is called again.
///
/// It returns early, with a warning, if the directory of the file can't be watched, as when there is
/// none or when the system gives no more watches, or once the watch has failed: whoever watches goes on
/// without the changes. A caller that would rather wait for the changes, as in a `select!`, sends to a
/// channel from `on_change`.
///
/// It is the directory of the file that is watched, for the file to be replaced, or removed and
/// made again. If the path is a symbolic link, what it leads to counts too, as in viper: the files
/// of a Kubernetes `ConfigMap` change by a link of their directory, `..data`, which all of them go
/// through. What changes in place in the directory that a link leads to is not seen, nor is, on a
/// network file system, what another machine changes.
pub async fn watch_file(ctx: CancellationToken, path: &Path, on_change: impl FnMut()) {
    let (sender, mut events) = channel(1);
    // For the first call
    let _ = sender.try_send(());
    let _watcher = match start_watcher(path, sender) {
        Ok(watcher) => watcher,
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "The file can't be watched: its changes won't be seen");
            return;
        }
    };
    tell_changes(&ctx, path, &mut events, on_change).await;
}

/// Calls `on_change` as the file at `path` changes, which `events` tells of, until `ctx` is cancelled,
/// or, with a warning, until the watch fails.
async fn tell_changes(
    ctx: &CancellationToken,
    path: &Path,
    events: &mut Receiver<()>,
    mut on_change: impl FnMut(),
) {
    let mut content = None;
    while let Some(change) = ctx.run_until_cancelled(next_change(events)).await {
        if change.is_none() {
            // Here, and not where an error comes: the thread of the watcher may end without one
            tracing::warn!(path = %path.display(), "The file is watched no more: its changes won't be seen");
            return;
        }
        let read = Some(fs::read(path).ok());
        if read != content {
            content = read;
            on_change();
        }
    }
}

/// Sends to `events` as the file at `path` changes, until the watcher is dropped.
fn start_watcher(path: &Path, events: Sender<()>) -> notify::Result<RecommendedWatcher> {
    let mut filter = EventFilter::new(path, events);
    // Not the reads of the file, which would tell of a change at each one
    let config = Config::default().with_event_kinds(EventKindMask::CORE);
    let mut watcher = RecommendedWatcher::new(move |event| filter.handle(event), config)?;
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    watcher.watch(dir, RecursiveMode::NonRecursive)?;
    Ok(watcher)
}

/// Waits until `events` has one, and then until they have stopped. None once the watch has failed.
async fn next_change(events: &mut Receiver<()>) -> Option<()> {
    events.recv().await?;
    while let Ok(Some(())) = timeout(QUIET, events.recv()).await {}
    Some(())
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
