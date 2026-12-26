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

use std::os::unix::fs::symlink;

use notify::EventKind;
use notify::event::Flag;
use oxia_rt::Runtime;

use super::*;

/// Far more than a change takes to be told.
const LONG: Duration = Duration::from_secs(30);

#[test]
fn test_watch_file_signals_write_and_closes_on_cancel() {
    let dir = TempDir::new("write");
    run(async {
        let ctx = CancellationToken::new();
        let path = dir.0.join("config.yaml");
        let mut changes = watch(&ctx, &path).await;

        fs::write(&path, "a: 1").unwrap();
        assert_eq!(next(&mut changes).await, Some(()));

        ctx.cancel();
        assert_eq!(next(&mut changes).await, None);
    });
}

#[test]
fn test_watch_file_returns_error_for_missing_directory() {
    let dir = TempDir::new("missing");
    let path = dir.0.join("missing").join("config.yaml");

    let error = watch_file(CancellationToken::new(), &path).unwrap_err();

    let prefix = format!("failed to watch {}: ", path.display());
    assert!(error.to_string().starts_with(&prefix), "{error}");
}

#[test]
fn test_watch_file_closes_when_the_watch_fails() {
    run(async {
        let (mut filter, mut events) = filter(Path::new("/nonexistent/config.yaml"));
        filter.handle(Err(notify::Error::generic("a failure")));
        assert_eq!(events.recv().await, None);
        // The events that follow are too late
        filter.handle(Ok(Event::new(EventKind::Any).set_flag(Flag::Rescan)));
    });
}

/// The events that the system dropped may be the file's.
#[test]
fn test_watch_file_signals_the_loss_of_events() {
    let (mut filter, mut events) = filter(Path::new("/nonexistent/config.yaml"));
    let other = Event::new(EventKind::Any).add_path("/nonexistent/other.yaml".into());
    filter.handle(Ok(other));
    assert!(events.try_recv().is_err());
    filter.handle(Ok(Event::new(EventKind::Other).set_flag(Flag::Rescan)));
    assert_eq!(events.try_recv(), Ok(()));
}

/// As editors save a file, and as the tools that write it at once do. The watch goes on with the
/// file that took the place of the first.
#[test]
fn test_watch_file_signals_the_file_replaced_by_a_rename() {
    let dir = TempDir::new("rename");
    let path = dir.0.join("config.yaml");
    fs::write(&path, "a: 0").unwrap();
    run(async {
        let mut changes = watch(&CancellationToken::new(), &path).await;
        for _ in 0..3 {
            let written = dir.0.join("config.yaml.tmp");
            fs::write(&written, "a: 1").unwrap();
            fs::rename(&written, &path).unwrap();
            assert_eq!(next(&mut changes).await, Some(()));
        }
    });
}

/// The kubelet writes a new version of a `ConfigMap` in a directory of its own, and swaps the link
/// that the paths of its files go through: no event names the file.
#[test]
fn test_watch_file_signals_the_update_of_a_config_map() {
    let dir = TempDir::new("config-map");
    let path = dir.0.join("config.yaml");
    let publish = |version: &str| {
        fs::create_dir(dir.0.join(version)).unwrap();
        fs::write(dir.0.join(version).join("config.yaml"), version).unwrap();
        symlink(version, dir.0.join("..data_tmp")).unwrap();
        fs::rename(dir.0.join("..data_tmp"), dir.0.join("..data")).unwrap();
    };
    publish("..1");
    symlink("..data/config.yaml", &path).unwrap();
    run(async {
        let mut changes = watch(&CancellationToken::new(), &path).await;
        for (former, version) in [("..1", "..2"), ("..2", "..3")] {
            publish(version);
            fs::remove_dir_all(dir.0.join(former)).unwrap();
            assert_eq!(next(&mut changes).await, Some(()));
            assert_eq!(fs::read_to_string(&path).unwrap(), version);
        }
    });
}

#[test]
fn test_watch_file_signals_the_file_that_comes_back() {
    let dir = TempDir::new("comes-back");
    let path = dir.0.join("config.yaml");
    fs::write(&path, "a: 0").unwrap();
    run(async {
        let mut changes = watch(&CancellationToken::new(), &path).await;
        for _ in 0..2 {
            fs::remove_file(&path).unwrap();
            assert_eq!(next(&mut changes).await, Some(()));
            fs::write(&path, "a: 1").unwrap();
            assert_eq!(next(&mut changes).await, Some(()));
        }
    });
}

/// The file is emptied, then written in two parts: each is told together with the next, and the
/// change is told once the file is whole.
#[test]
fn test_watch_file_signals_a_save_once_it_is_whole() {
    run(async {
        let (events, received) = channel(1);
        let mut changes = FileChanges {
            ctx: CancellationToken::new(),
            events: received,
            _watcher: RecommendedWatcher::new(|_| (), Config::default()).unwrap(),
        };
        let parts = std::cell::Cell::new(0);
        let save = async {
            for _ in 0..3 {
                parts.set(parts.get() + 1);
                events.send(()).await.unwrap();
                oxia_rt::sleep(QUIET / 10).await;
            }
            std::future::pending::<()>().await;
        };
        tokio::select! {
            changed = changes.next() => assert_eq!((changed, parts.get()), (Some(()), 3)),
            () = save => unreachable!("it waits for ever"),
        }
    });
}

/// The reads of the file are no changes: whoever reads it at each one would never stop.
#[test]
fn test_watch_file_leaves_out_the_reads() {
    let dir = TempDir::new("reads");
    let path = dir.0.join("config.yaml");
    fs::write(&path, "a: 0").unwrap();
    run(async {
        let mut changes = watch(&CancellationToken::new(), &path).await;
        fs::read(&path).unwrap();
        fs::write(dir.0.join("other.yaml"), "").unwrap();
        assert!(timeout(QUIET * 5, changes.next()).await.is_err());
    });
}

fn run(test: impl Future<Output = ()>) {
    Runtime::block_on_compio(|_| test).unwrap();
}

/// The watch of the file at `path`, past its first change, which is of what came before it.
async fn watch(ctx: &CancellationToken, path: &Path) -> FileChanges {
    let mut changes = watch_file(ctx.clone(), path).unwrap();
    assert_eq!(next(&mut changes).await, Some(()));
    changes
}

async fn next(changes: &mut FileChanges) -> Option<()> {
    timeout(LONG, changes.next()).await.expect("a change")
}

fn filter(path: &Path) -> (EventFilter, Receiver<()>) {
    let (sender, events) = channel(1);
    (EventFilter::new(path, sender), events)
}

/// A directory of the test's, removed after it.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> TempDir {
        let dir = std::env::temp_dir().join(format!("oxia-file-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
