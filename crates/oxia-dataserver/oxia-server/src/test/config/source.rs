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

use std::cell::RefCell;
use std::fs;
use std::time::Duration;

use oxia_db::tests::CapturedLogs;
use oxia_rt::{block_on_compio, spawn};
use tracing::Level;

use super::*;

/// A configuration that never changes has no file to follow.
#[test]
fn test_data_server_config_without_a_file() {
    block_on_compio(async {
        let config = DataServerConfig::from(Config::default());
        assert_eq!(config.config(), &Config::default());
        config.follow(CancellationToken::new()).await;
    })
    .unwrap();
}

/// The changes of the file are applied over the flags, one that came before the watch too. A version
/// that is refused is left out, and the same one, written in another way, is no change.
#[test]
fn test_data_server_config_follows_its_file() {
    let logs = CapturedLogs::new(Level::INFO);
    let dir = Dir::new("follows");
    let path = dir.0.join("dataserver.yaml");
    let level = |level: &str| format!("observability: {{ log: {{ level: {level} }} }}\n");
    fs::write(&path, level("info")).unwrap();
    let mut flags = Config::default();
    flags.storage.wal.dir = PathBuf::from("wal-of-the-flags");
    let config = DataServerConfig::read(&path, flags).unwrap();
    assert_eq!(
        config.config().storage.wal.dir,
        Path::new("wal-of-the-flags")
    );
    fs::write(&path, level("warn")).unwrap();

    let seen = RefCell::new(0);
    // Waits for the next line of the logs that starts with `line`
    let logged = async |line: &str| {
        for _ in 0..1000 {
            let lines = logs.lines("");
            let next = lines
                .iter()
                .skip(*seen.borrow())
                .position(|l| l.contains(line));
            if let Some(next) = next {
                let at = *seen.borrow() + next;
                *seen.borrow_mut() = at + 1;
                return lines[at].clone();
            }
            oxia_rt::sleep(Duration::from_millis(10)).await;
        }
        panic!("no {line:?} in {:?}", logs.lines(""));
    };
    block_on_compio(async {
        let ctx = CancellationToken::new();
        let following = spawn(config.follow(ctx.clone()));
        let changed = logged("configuration file has changed.").await;
        assert!(changed.contains("wal-of-the-flags"), "{changed}");

        fs::write(&path, "server: [").unwrap();
        logged("parse updated configuration file failed").await;
        fs::write(&path, format!("# The same\n{}", level("warn"))).unwrap();
        // Longer than a change takes to be seen
        oxia_rt::sleep(Duration::from_millis(500)).await;
        let changes = logs.lines("configuration file has changed.");
        assert_eq!(changes.len(), 1, "{changes:?}");
        assert!(logs.lines("Some changes").is_empty());

        fs::write(&path, "server: { cores: 3 }\n").unwrap();
        logged("configuration file has changed.").await;
        logged("Some changes of the configuration apply only once").await;

        ctx.cancel();
        following.await.unwrap();
    })
    .unwrap();
}

/// Only the level of the logs applies while a server runs.
#[test]
fn test_needs_restart() {
    let started_with = Config::default();
    let mut current = started_with.clone();
    current.observability.log.level = "debug".to_owned();
    assert!(!needs_restart(&started_with, &current));
    current.server.cores = 3;
    assert!(needs_restart(&started_with, &current));
}

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("oxia-config-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
