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

use std::cell::Cell;
use std::path::PathBuf;

use grpc_compio::transport;
use oxia_ds_server::error::DataServerError;

use super::*;

/// Another socket takes a port between the pick and the server: the server starts on others.
#[compio::test]
async fn test_start_picks_other_ports_when_one_is_taken() {
    let dir = DataDir::new("taken");
    let (taken, _listener) = taken_address();
    let picks = Cell::new(0);
    let pick = || {
        picks.set(picks.get() + 1);
        if picks.get() == 2 {
            return Ok((taken.clone(), UdpSocket::bind("127.0.0.1:0")?));
        }
        free_address()
    };

    let server = Serving::start_on(pick, dir.config(), ReplicationProviderFactory::default()).await;
    let server = server.unwrap();

    assert_ne!(server.public, taken);
    assert!(answers(&server.internal).await && answers(&server.public).await);
    assert!(picks.get() >= 4, "{}", picks.get());
    server.close().await.unwrap();
}

/// Each port that it picks is taken: it gives up, with why.
#[compio::test]
async fn test_start_fails_when_every_port_is_taken() {
    let dir = DataDir::new("all-taken");
    let (taken, _listener) = taken_address();
    let picks = Cell::new(0);
    let pick = || {
        picks.set(picks.get() + 1);
        if picks.get() % 2 == 0 {
            return Ok((taken.clone(), UdpSocket::bind("127.0.0.1:0")?));
        }
        free_address()
    };

    let server = Serving::start_on(pick, dir.config(), ReplicationProviderFactory::default()).await;

    let error = server.unwrap_err();
    assert!(is_address_in_use(&error), "{error}");
    assert_eq!(picks.get(), 2 * START_ATTEMPTS);
}

/// What another port wouldn't change, here a log in the directory of the database, fails at once.
#[compio::test]
async fn test_start_fails_at_once_on_another_error() {
    let dir = DataDir::new("other-error");
    let mut config = dir.config();
    config.storage.wal.dir = config.storage.database.dir.clone();
    let mut picks = 0;
    let pick = || {
        picks += 1;
        free_address()
    };

    let server = Serving::start_on(pick, config, ReplicationProviderFactory::default()).await;

    let error = server.unwrap_err();
    assert!(matches!(error, NodeError::Start(_)), "{error}");
    assert!(!is_address_in_use(&error), "{error}");
    assert_eq!(picks, 2);
}

/// The slots bind a port after the server has checked it, and fail with an error of their own.
#[test]
fn test_is_address_in_use_when_a_slot_fails_to_bind() {
    let bind = |kind: io::ErrorKind| {
        let addr = (Ipv4Addr::LOCALHOST, 1).into();
        let source = kind.into();
        NodeError::Start(DataServerError::from(transport::Error::Bind {
            addr,
            source,
        }))
    };

    assert!(is_address_in_use(&bind(io::ErrorKind::AddrInUse)));
    assert!(!is_address_in_use(&bind(io::ErrorKind::PermissionDenied)));
}

/// An address that the listener has.
fn taken_address() -> (String, TcpListener) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    (listener.local_addr().unwrap().to_string(), listener)
}

struct DataDir(PathBuf);

impl DataDir {
    fn new(name: &str) -> Self {
        let name = format!("oxia-maelstrom-serving-{name}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        DataDir(dir)
    }

    fn config(&self) -> Config {
        let mut config = Config::default();
        config.server.cores = 1;
        config.storage.database.dir = self.0.join("db");
        config.storage.wal.dir = self.0.join("wal");
        config.observability.metric.enabled = Some(false);
        config
    }
}

impl Drop for DataDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
