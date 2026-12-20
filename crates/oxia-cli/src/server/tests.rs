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

use super::*;

#[test]
fn test_watch_config_publishes_the_changes_of_the_config_file() {
    let dir = std::env::temp_dir().join(format!("oxia-rs-sconfig-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("dataserver.yaml");
    let level = |level: &str| format!("observability:\n  log:\n    level: {level}\n");
    fs::write(&path, level("info")).unwrap();
    let (publish, mut options) = watch::channel(Options::read(&path).unwrap());
    watch_config(path.clone(), publish).unwrap();

    replace(&path, "server: [");
    thread::sleep(CONFIG_POLL_INTERVAL * 2);
    assert!(!options.has_changed().unwrap());
    replace(&path, &level("debug"));
    let changed = (0..100).any(|_| {
        thread::sleep(CONFIG_POLL_INTERVAL / 10);
        options.has_changed().unwrap()
    });
    assert!(changed);
    let current = options.borrow_and_update().clone();
    assert_eq!(current.observability.log.level, "debug");
    thread::sleep(CONFIG_POLL_INTERVAL * 2);
    assert!(!options.has_changed().unwrap());
    drop(options);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn test_catch_signals_keeps_the_signals_caught_during_the_start() {
    use rustix::process::{Signal, getpid, kill_process};

    let signals = catch_signals().unwrap();
    for signal in [Signal::TERM, Signal::INT].repeat(50) {
        kill_process(getpid(), signal).unwrap();
        signals.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    assert!(signals.try_recv().is_err());
}

/// Replaces the file at `path` with `content` at once, as a rename, so that
/// the watch never reads it truncated.
fn replace(path: &std::path::Path, content: &str) {
    let written = path.with_extension("tmp");
    fs::write(&written, content).unwrap();
    fs::rename(&written, path).unwrap();
}
