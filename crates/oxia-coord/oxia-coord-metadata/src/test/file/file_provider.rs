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

use std::io::{BufRead, BufReader};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::PathBuf;
use std::pin::pin;
use std::process::{Command, Stdio, id};

use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, ClusterStatus, Namespace};
use oxia_rt::timeout;

use super::*;
use crate::Metadata;

/// Enough for a coordinator that waits for the leadership to try twice.
const SHORT: Duration = Duration::from_millis(250);

/// Far more than anything takes.
const LONG: Duration = Duration::from_secs(30);

const STATUS: &str = "cluster-status.json";
const CONFIG: &str = "cluster.yaml";

/// Where a store of the status has its copy while it is under way.
const COPY: &str = ".cluster-status.json.storing";

/// The documents that Go's codec_test.go writes.
const GO: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../oxiad/common/metadata/codec/testdata"
);

/// A directory of the test's, removed after it.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> TempDir {
        let directory = std::env::temp_dir().join(format!("oxia-coord-metadata-{name}-{}", id()));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).unwrap();
        TempDir(directory)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn config(&self) -> FileConfig {
        FileConfig {
            directory: self.0.clone(),
            ..Default::default()
        }
    }

    fn provider(&self, name: &str) -> FileProvider {
        FileProvider::try_new(CancellationToken::new(), &self.config(), name).unwrap()
    }

    fn metadata(&self, name: &str) -> Rc<Metadata<FileProvider>> {
        Metadata::new(CancellationToken::new(), self.provider(name), name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// A configuration with this many data servers, as an operator writes it.
fn config_yaml(servers: usize) -> String {
    let servers = (0..servers).map(|n| format!("- {{public: s{n}:6648, internal: s{n}:6649}}\n"));
    let namespaces = "namespaces: [{name: default, replicationFactor: 1, initialShardCount: 1}]\n";
    format!("{namespaces}servers:\n{}", servers.collect::<String>())
}

async fn assert_waits<T>(leads: impl Future<Output = T>) {
    assert!(timeout(SHORT, leads).await.is_err(), "the lock is held");
}

async fn assert_leads(leads: impl Future<Output = Result<(), MetadataError>>) {
    timeout(LONG, leads)
        .await
        .expect("the lock is free")
        .unwrap();
}

/// The leadership is an exclusive lock on the file of the status, until the provider closes.
#[compio::test]
async fn test_wait_to_become_leader_is_exclusive_until_close() {
    let directory = TempDir::new("exclusive");
    let leader = directory.provider("leader");
    // It doesn't lead
    leader.leadership_lost().await;
    leader.become_leader().await.unwrap();
    // As the file that Go makes
    let made = fs::metadata(directory.path(STATUS)).unwrap();
    assert_eq!(made.permissions().mode() & 0o777, 0o600);
    // It leads already
    leader.become_leader().await.unwrap();

    let follower = directory.provider("follower");
    let mut leads = pin!(follower.become_leader());
    assert_waits(leads.as_mut()).await;

    // A store writes over the locked file: the lock must survive it
    let status = ClusterStatus::default();
    let version = leader.store(&status, &Version::Missing).await.unwrap();
    assert_eq!(
        leader.load().await.unwrap(),
        Versioned {
            document: status,
            version
        }
    );
    assert_waits(leads.as_mut()).await;
    assert_waits(leader.leadership_lost()).await;

    leader.close().await;
    assert_leads(leads).await;
    leader.leadership_lost().await;
    follower.close().await;
}

/// The close of a provider that never led leaves the lock to the one that does.
#[compio::test]
async fn test_close_without_leadership() {
    let directory = TempDir::new("close-without-leadership");
    let leader = directory.provider("leader");
    leader.become_leader().await.unwrap();
    directory.provider("other").close().await;

    let follower = directory.provider("follower");
    let mut leads = pin!(follower.become_leader());
    assert_waits(leads.as_mut()).await;
    // As a process that dies
    drop(leader);
    assert_leads(leads).await;
    follower.close().await;
}

#[compio::test]
async fn test_wait_to_become_leader_fails_when_lock_file_cannot_be_opened() {
    let directory = TempDir::new("no-lock-file");
    let provider = directory.provider("test");
    // The file is made for the lock, in a directory that has to be there
    fs::remove_dir_all(&directory.0).unwrap();
    let error = provider.become_leader().await.unwrap_err().to_string();
    let path = directory.path(STATUS);
    assert!(
        error.contains(&format!("failed to acquire lock on {}", path.display())),
        "{error}"
    );
    assert_eq!(provider.leader(), None);
    provider.close().await;
}

/// The close of a coordinator that waits for the leadership ends the wait, and leaves the lock to the one
/// that leads.
#[compio::test]
async fn test_close_ends_wait_to_become_leader() {
    let directory = TempDir::new("close-ends-wait");
    let leader = directory.provider("leader");
    leader.become_leader().await.unwrap();

    let waiting = directory.provider("waiting");
    let mut leads = pin!(waiting.become_leader());
    assert_waits(leads.as_mut()).await;
    waiting.close().await;
    let result = timeout(LONG, leads).await.expect("the wait ends");
    assert!(matches!(result, Err(MetadataError::Closed)));

    let follower = directory.provider("follower");
    let mut leads = pin!(follower.become_leader());
    assert_waits(leads.as_mut()).await;
    leader.close().await;
    assert_leads(leads).await;
    follower.close().await;
}

/// The lock is `flock`'s, as in Go: the command of that name takes the same one.
#[compio::test]
async fn test_leadership_excludes_the_flock_command() {
    let directory = TempDir::new("flock-command");
    let provider = directory.provider("test");
    provider.become_leader().await.unwrap();
    let path = directory.path(STATUS);
    let try_lock = || {
        Command::new("flock")
            .arg("-n")
            .arg(&path)
            .arg("true")
            .status()
    };
    let Ok(status) = try_lock() else {
        return; // There is no such command here
    };
    assert_eq!(status.code(), Some(1));
    provider.close().await;
    assert!(try_lock().unwrap().success());

    // The other way round: it has the lock until its input ends
    let mut command = Command::new("flock");
    command.arg(&path).args(["-c", "echo locked; read -r _"]);
    let mut holder = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(holder.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line, "locked\n");
    let provider = directory.provider("test");
    let mut leads = pin!(provider.become_leader());
    assert_waits(leads.as_mut()).await;
    drop(holder.stdin.take());
    assert_leads(leads).await;
    provider.close().await;
    holder.wait().unwrap();
}

#[test]
fn test_new_provider_fails_when_parent_is_a_file() {
    let directory = TempDir::new("parent-is-a-file");
    let file = directory.path("file");
    fs::write(&file, "").unwrap();
    for name in ["status", "config"] {
        let mut config = directory.config();
        let path = match name {
            "status" => &mut config.status_name,
            _ => &mut config.config_name,
        };
        *path = file.join("directory/metadata");
        let error = FileProvider::try_new(CancellationToken::new(), &config, "test").unwrap_err();
        assert!(
            matches!(error, MetadataError::ProviderFailed(_)),
            "{name}: {error}"
        );
    }
}

#[test]
fn test_new_provider_fails_when_parent_cannot_be_created() {
    let directory = TempDir::new("read-only");
    fs::set_permissions(&directory.0, fs::Permissions::from_mode(0o500)).unwrap();
    if fs::create_dir(directory.path("any")).is_ok() {
        return; // Root can
    }
    let mut config = directory.config();
    config.directory.push("directory");
    let error = FileProvider::try_new(CancellationToken::new(), &config, "test").unwrap_err();
    assert!(error.to_string().contains("Permission denied"), "{error}");
}

/// Go's returns the name of the coordinator whether it leads or not.
#[compio::test]
async fn test_provider_get_leader_name_returns_name() {
    let directory = TempDir::new("leader-name");
    let provider = directory.provider("test");
    assert_eq!(provider.leader(), None);
    provider.become_leader().await.unwrap();
    assert_eq!(provider.leader().as_deref(), Some("test"));
    provider.close().await;
    assert_eq!(provider.leader(), None);
}

#[compio::test]
async fn test_provider_load_fails_when_path_is_a_directory() {
    let directory = TempDir::new("path-is-a-directory");
    let provider = directory.provider("test");
    fs::create_dir(directory.path(STATUS)).unwrap();
    let error = provider.load::<ClusterStatus>().await.unwrap_err();
    assert!(matches!(error, MetadataError::ProviderFailed(_)), "{error}");
    provider.close().await;
}

#[compio::test]
async fn test_provider_store_fails_when_file_cannot_be_read() {
    let directory = TempDir::new("store-cannot-read");
    let provider = directory.provider("test");
    let loaded = provider.load::<ClusterStatus>().await.unwrap();
    // The file is replaced by something that can't be read
    fs::create_dir(directory.path(STATUS)).unwrap();
    let stored = provider.store(&loaded.document, &loaded.version).await;
    assert!(matches!(stored, Err(MetadataError::ProviderFailed(_))));
    provider.close().await;
}

/// The conformance tests of Go's providers, on files.
#[compio::test]
async fn test_provider() {
    let directory = TempDir::new("provider");
    let provider = directory.provider("test");
    let status = |id: &str| ClusterStatus {
        instance_id: id.to_owned(),
        ..Default::default()
    };
    // The lock makes an empty file, which isn't a document yet
    provider.become_leader().await.unwrap();
    let missing = Versioned {
        document: ClusterStatus::default(),
        version: Version::Missing,
    };
    assert_eq!(provider.load().await.unwrap(), missing);
    let unknown = Version::Stored(String::new());
    provider.store(&status("a"), &unknown).await.unwrap_err();

    let first = provider
        .store(&status("a"), &Version::Missing)
        .await
        .unwrap();
    let second = provider.store(&status("b"), &first).await.unwrap();
    for version in [&Version::Missing, &first] {
        let error = provider.store(&status("c"), version).await.unwrap_err();
        assert!(
            matches!(error, MetadataError::VersionOutdated(DocumentKind::Status)),
            "{error}"
        );
    }
    let loaded = provider.load::<ClusterStatus>().await.unwrap();
    assert_eq!(
        (loaded.document, loaded.version),
        (status("b"), second.clone())
    );

    // Someone else writes the file, which a store doesn't write over
    fs::write(directory.path(STATUS), "instanceId: d\n").unwrap();
    provider.store(&status("c"), &second).await.unwrap_err();
    assert_eq!(
        provider.load::<ClusterStatus>().await.unwrap().document,
        status("d")
    );
    provider.close().await;
}

/// The coordinator that leads ends the store that the one before it didn't, and no other one touches it.
#[compio::test]
async fn test_leader_ends_the_store_of_the_one_before_it() {
    let directory = TempDir::new("cut-store");
    let copy = directory.path(COPY);
    fs::write(directory.path(STATUS), "").unwrap();
    fs::write(&copy, "instanceId: a\n").unwrap();
    let provider = directory.provider("test");
    let standby = provider.load::<ClusterStatus>().await.unwrap();
    assert_eq!(standby.version, Version::Missing);
    assert!(copy.exists());

    provider.become_leader().await.unwrap();
    let loaded = provider.load::<ClusterStatus>().await.unwrap();
    assert_eq!(loaded.document.instance_id, "a");
    assert!(!copy.exists());
    assert_eq!(
        fs::read_to_string(directory.path(STATUS)).unwrap(),
        "instanceId: a\n"
    );
    provider.close().await;
}

/// The lock is given back once the store that is under way has ended, whether the leader closes or its owner
/// drops it: it never writes in the time of the next leader.
#[compio::test]
async fn test_leadership_is_given_back_after_the_store() {
    for closes in [true, false] {
        let directory = TempDir::new("close-during-store");
        let leader = directory.provider("leader");
        leader.become_leader().await.unwrap();
        // Large enough for its write to take a while
        let status = ClusterStatus {
            instance_id: "a".repeat(1 << 20),
            ..Default::default()
        };
        {
            let mut storing = pin!(leader.store(&status, &Version::Missing));
            tokio::select! {
                biased;
                _ = storing.as_mut() => unreachable!("the disk takes longer"),
                () = oxia_rt::yield_now() => {}
            }
            if closes {
                leader.close().await;
                // Not one of its writes is left
                assert!(!directory.path(COPY).exists());
                let stored = fs::metadata(directory.path(STATUS)).unwrap();
                assert!(stored.len() > status.instance_id.len() as u64);
                storing.await.unwrap();
            }
        }
        if closes {
            // Neither is there another one
            let stored = leader
                .store(&status, &Version::Stored("1".to_owned()))
                .await;
            assert!(matches!(stored, Err(MetadataError::Closed)));
            let loaded = leader.load::<ClusterStatus>().await;
            assert!(matches!(loaded, Err(MetadataError::Closed)));
        } else {
            drop(leader);
        }
        let next = directory.provider("next");
        timeout(LONG, next.become_leader()).await.unwrap().unwrap();
        assert!(!directory.path(COPY).exists());
        assert_eq!(next.load::<ClusterStatus>().await.unwrap().document, status);
        next.close().await;
    }
}

/// The files that Go's codec writes, under the names that Go gives them, and what this provider writes over
/// them, which is the same as in `testdata/document`, where Go reads it.
#[compio::test]
async fn test_provider_takes_over_the_files_of_go() {
    let directory = TempDir::new("files-of-go");
    for (from, to) in [("status.yaml", STATUS), ("configuration.yaml", CONFIG)] {
        fs::copy(Path::new(GO).join(from), directory.path(to)).unwrap();
    }
    let provider = directory.provider("test");
    provider.become_leader().await.unwrap();
    let status = provider.load::<ClusterStatus>().await.unwrap();
    let config = provider.load::<ClusterConfiguration>().await.unwrap();
    assert!(!status.document.namespaces.is_empty() && !config.document.servers.is_empty());

    provider
        .store(&status.document, &status.version)
        .await
        .unwrap();
    provider
        .store(&config.document, &config.version)
        .await
        .unwrap();
    provider.close().await;
    let rust = Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/document");
    for (from, to) in [("status.yaml", STATUS), ("configuration.yaml", CONFIG)] {
        let written = fs::read_to_string(directory.path(to)).unwrap();
        assert_eq!(written, fs::read_to_string(rust.join(from)).unwrap());
    }
}

/// An editor saves the file of the configuration in place, or replaces it. The status is nobody else's.
#[compio::test]
async fn test_config_changed_by_an_editor() {
    let directory = TempDir::new("editor");
    let path = directory.path(CONFIG);
    fs::write(&path, config_yaml(1)).unwrap();
    let provider = directory.provider("test");
    // It may have changed before the watch began
    provider.config_changed().await;
    let mut loaded = provider.load::<ClusterConfiguration>().await.unwrap();
    for servers in 2..6 {
        if servers % 2 == 0 {
            fs::write(&path, config_yaml(servers)).unwrap();
        } else {
            fs::write(directory.path("saved"), config_yaml(servers)).unwrap();
            fs::rename(directory.path("saved"), &path).unwrap();
        }
        timeout(LONG, provider.config_changed()).await.unwrap();
        let changed = provider.load::<ClusterConfiguration>().await.unwrap();
        assert_eq!(changed.document.servers.len(), servers);
        assert_ne!(changed.version, loaded.version);
        loaded = changed;
    }
    fs::write(directory.path(STATUS), "instanceId: a\n").unwrap();
    assert!(timeout(SHORT, provider.config_changed()).await.is_err());
    provider.close().await;
}

/// The kubelet swaps the link that the paths of the files of a `ConfigMap` go through.
#[compio::test]
async fn test_config_changed_by_a_config_map() {
    let directory = TempDir::new("config-map");
    let publish = |servers: usize| {
        let version = directory.path(&format!("..{servers}"));
        fs::create_dir(&version).unwrap();
        fs::write(version.join(CONFIG), config_yaml(servers)).unwrap();
        symlink(&version, directory.path("..data_tmp")).unwrap();
        fs::rename(directory.path("..data_tmp"), directory.path("..data")).unwrap();
    };
    publish(1);
    symlink(Path::new("..data").join(CONFIG), directory.path(CONFIG)).unwrap();
    let provider = directory.provider("test");
    provider.config_changed().await;
    provider.load::<ClusterConfiguration>().await.unwrap();
    publish(2);
    timeout(LONG, provider.config_changed()).await.unwrap();
    let changed = provider.load::<ClusterConfiguration>().await.unwrap();
    assert_eq!(changed.document.servers.len(), 2);
    provider.close().await;
}

/// Without a directory, the names are paths, as in Go: of the working directory, unless they are absolute.
#[compio::test]
async fn test_file_config() {
    let paths = |config: &FileConfig| {
        let provider = FileProvider::try_new(CancellationToken::new(), config, "test").unwrap();
        (
            provider.status.path().to_owned(),
            provider.configuration.path().to_owned(),
        )
    };
    let directory = TempDir::new("paths");
    let (status, config) = (directory.path(STATUS), directory.path(CONFIG));
    assert_eq!(paths(&directory.config()), (status.clone(), config.clone()));
    let absolute = FileConfig {
        directory: PathBuf::new(),
        status_name: status.clone(),
        config_name: config.clone(),
    };
    assert_eq!(paths(&absolute), (status, config));
    let relative = (Path::new(".").join(STATUS), Path::new(".").join(CONFIG));
    assert_eq!(paths(&FileConfig::default()), relative);
}

/// A coordinator leads, changes both documents and closes, and the next one finds them.
#[compio::test]
async fn test_metadata_handover() {
    let directory = TempDir::new("handover");
    fs::write(directory.path(CONFIG), config_yaml(1)).unwrap();
    let first = directory.metadata("first");
    first.become_leader().await.unwrap();
    assert_eq!(first.allocate_shard_ids(4).await.unwrap(), 0);
    let namespace = Namespace {
        name: "other".to_owned(),
        replication_factor: 1,
        initial_shard_count: 1,
        ..Default::default()
    };
    first.create_namespace(namespace).await.unwrap();
    let (status, config) = (first.status().await.unwrap(), first.config().await.unwrap());
    assert!(!status.instance_id.is_empty());

    let second = directory.metadata("second");
    let mut leads = pin!(second.become_leader());
    assert_waits(leads.as_mut()).await;
    first.close().await;
    assert_leads(leads).await;
    assert_eq!(second.leader().as_deref(), Some("second"));
    assert_eq!(second.status().await.unwrap(), status);
    assert_eq!(second.config().await.unwrap(), config);
    assert_eq!(config.namespaces.len(), 2);
    assert_eq!(second.allocate_shard_ids(1).await.unwrap(), 4);
    second.close().await;
}

/// A configuration that an operator breaks leaves the last one that could be read, until it is correct.
#[compio::test]
async fn test_metadata_keeps_the_last_configuration() {
    let directory = TempDir::new("broken-configuration");
    let path = directory.path(CONFIG);
    fs::write(&path, config_yaml(1)).unwrap();
    let metadata = directory.metadata("test");
    metadata.become_leader().await.unwrap();
    let mut configs = metadata.watch_config();
    assert_eq!(
        timeout(LONG, configs.next()).await.unwrap().servers.len(),
        1
    );

    for broken in ["servers: [unterminated", ""] {
        fs::write(&path, broken).unwrap();
        assert!(timeout(SHORT, configs.next()).await.is_err());
        assert_eq!(metadata.config().await.unwrap().servers.len(), 1);
    }
    fs::write(&path, config_yaml(3)).unwrap();
    assert_eq!(
        timeout(LONG, configs.next()).await.unwrap().servers.len(),
        3
    );
    metadata.close().await;
}
