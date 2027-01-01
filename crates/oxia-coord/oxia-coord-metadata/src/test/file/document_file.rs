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

use oxia_proto::io::oxia::proto::v1::{
    ClusterStatus, DataServerIdentity, NamespaceStatus, ShardMetadata,
};
use roble::sim::SimFs;

use super::*;

const DIR: &str = "dir";

/// A disk with the directory of the file, which a crash keeps, as one that is there before the coordinator.
/// Nobody makes the name of one that the provider makes durable, as in Go.
async fn disk() -> SimFs {
    let fs = SimFs::new();
    fs.mkdir_all(Path::new(DIR)).await.unwrap();
    fs.sync_dir(Path::new(".")).await.unwrap();
    fs
}

fn file(fs: &SimFs) -> DocumentFile<SimFs> {
    DocumentFile::new(fs.clone(), Path::new(DIR).join("status"))
}

/// A status whose YAML isn't the beginning of another one's.
fn status(instance_id: &str) -> ClusterStatus {
    ClusterStatus {
        instance_id: instance_id.to_owned(),
        ..Default::default()
    }
}

/// What the next coordinator that leads finds, with its version.
async fn take_over(fs: &SimFs) -> (DocumentFile<SimFs>, Versioned<ClusterStatus>) {
    let next = file(fs);
    next.recover::<ClusterStatus>().await.unwrap();
    let loaded = next.load().await.unwrap();
    (next, loaded)
}

async fn names(fs: &SimFs) -> Vec<PathBuf> {
    let files = fs.list(Path::new(DIR)).await.unwrap();
    files.into_iter().map(|file| file.name).collect()
}

/// Cuts a store at each of its operations, by an error of the disk that ends the process too, or by a crash
/// of the machine. The next coordinator finds the document from before the store, or the new one.
#[compio::test]
async fn test_store_cut_at_each_operation() {
    for old in [ClusterStatus::default(), status("old")] {
        for is_crash in [false, true] {
            // Which documents a store that failed left
            let mut left = Vec::new();
            for operation in 1.. {
                let fs = disk().await;
                let mut version = Version::Missing;
                if old != ClusterStatus::default() {
                    version = file(&fs).store(&old, &version).await.unwrap();
                }
                let cut = file(&fs);
                assert_eq!(
                    cut.load().await.unwrap(),
                    Versioned {
                        document: old.clone(),
                        version: version.clone()
                    }
                );

                fs.fail_at(operation);
                let stored = cut.store(&status("new"), &version).await;
                fs.stop_failing();
                if is_crash {
                    fs.crash();
                }
                let (next, loaded) = take_over(&fs).await;
                assert!(
                    [&old, &status("new")].contains(&&loaded.document),
                    "{operation}: {loaded:?}"
                );

                // It goes on from there
                next.store(&status("newer"), &loaded.version).await.unwrap();
                assert_eq!(names(&fs).await, [Path::new("status")], "{operation}");
                assert_eq!(take_over(&fs).await.1.document, status("newer"));
                if stored.is_ok() {
                    assert_eq!(loaded.document, status("new"), "{operation}");
                    break;
                }
                left.push(loaded.document);
            }
            assert!(
                left.contains(&old) && left.contains(&status("new")),
                "{left:?}"
            );
        }
    }
}

/// The process goes on after a store that failed, and finds what is stored under another version.
#[compio::test]
async fn test_store_failed_is_loaded_again() {
    let fs = SimFs::new();
    let file = file(&fs);
    let first = file.store(&status("a"), &Version::Missing).await.unwrap();
    let before = fs.ops();
    let mut version = file.store(&status("b"), &first).await.unwrap();
    let operations = fs.ops() - before;
    // The last ones: the write, which leaves the file empty, its sync, and the removal of the copy
    for (id, operation) in [
        ("c", operations - 2),
        ("d", operations - 1),
        ("e", operations),
    ] {
        fs.fail_at(operation);
        let error = file.store(&status(id), &version).await.unwrap_err();
        fs.stop_failing();
        assert!(matches!(error, MetadataError::ProviderFailed(_)), "{error}");
        file.recover::<ClusterStatus>().await.unwrap();
        let loaded = file.load::<ClusterStatus>().await.unwrap();
        assert_eq!(loaded.document, status(id));
        assert_ne!(loaded.version, version);
        version = loaded.version;
    }
}

/// What the file holds once the next leader has ended the store of `copy`, where the file held `content`.
async fn recovered(content: Option<&[u8]>, copy: &str) -> String {
    let fs = SimFs::new();
    let file = file(&fs);
    replace_file(&fs, &file.copy_path, copy.into())
        .await
        .unwrap();
    if let Some(content) = content {
        replace_file(&fs, &file.path, content.to_vec())
            .await
            .unwrap();
    }
    file.recover::<ClusterStatus>().await.unwrap();
    assert_eq!(names(&fs).await, [Path::new("status")]);
    let recovered = read_file(&fs, &file.path).await.unwrap().unwrap();
    // Nothing is left to do
    file.recover::<ClusterStatus>().await.unwrap();
    assert_eq!(
        read_file(&fs, &file.path).await.unwrap().unwrap(),
        recovered
    );
    String::from_utf8(recovered).unwrap()
}

/// A crash leaves the beginning of the document at any place, and one of the machine may leave zeros in the
/// place of the rest, or of any part. Whatever is left, the copy has the document.
#[compio::test]
async fn test_recover_the_store_cut_at_each_byte() {
    let shard = ShardMetadata {
        term: 7,
        leader: DataServerIdentity {
            public: "s1:6648".to_owned(),
            internal: "s1:6649".to_owned(),
            ..Default::default()
        }
        .into(),
        ..Default::default()
    };
    let namespace = NamespaceStatus {
        replication_factor: 1,
        shards: (0..3).map(|id| (id, shard.clone())).collect(),
        ..Default::default()
    };
    let whole = ClusterStatus {
        namespaces: [
            ("a".to_owned(), namespace.clone()),
            ("b".to_owned(), namespace),
        ]
        .into(),
        shard_id_generator: 6,
        ..status("instance")
    };
    let copy = whole.to_yaml().unwrap();
    assert_eq!(recovered(None, &copy).await, copy);

    let mut documents = 0;
    for cut in 0..=copy.len() {
        let (beginning, rest) = copy.as_bytes().split_at(cut);
        documents += usize::from(cut < copy.len() && parse::<ClusterStatus>(beginning).is_ok());
        assert_eq!(recovered(Some(beginning), &copy).await, copy, "{cut}");

        let zeros = |length: usize| vec![0; length];
        let whole_length = [beginning, &zeros(rest.len())].concat();
        assert_eq!(recovered(Some(&whole_length), &copy).await, copy, "{cut}");
        let shorter = [beginning, &zeros(rest.len() / 2)].concat();
        assert_eq!(recovered(Some(&shorter), &copy).await, copy, "{cut}");
        let end_only = [&zeros(cut), rest].concat();
        assert_eq!(recovered(Some(&end_only), &copy).await, copy, "{cut}");
    }
    // Many beginnings are documents too, with fewer shards or without their leader
    assert!(documents > 10, "{documents}");
}

/// The store didn't begin to write the file, or someone wrote another document since, which a leftover copy
/// doesn't replace. What isn't a document goes back to the last one that was stored.
#[compio::test]
async fn test_recover_keeps_another_document() {
    let copy = "instanceId: copy\nshardIdGenerator: 5\n";
    let longer = format!("{copy}dataServers: {{}}\n");
    for other in ["instanceId: other\n", "shardIdGenerator: 5\n", &longer] {
        assert_eq!(recovered(Some(other.as_bytes()), copy).await, other);
    }
    for broken in [
        b"instanceId: [unterminated".as_slice(),
        b"instanceId: \xff\n",
        b"# only a comment\n",
    ] {
        assert_eq!(recovered(Some(broken), copy).await, copy);
    }
}

/// While the file can't be read or written, the copy stays, for a process that dies and for a machine that
/// crashes.
#[compio::test]
async fn test_recover_cut_at_each_operation() {
    let copy = status("copy").to_yaml().unwrap();
    for is_crash in [false, true] {
        for operation in 1.. {
            let fs = disk().await;
            let file = file(&fs);
            replace_file(&fs, &file.path, vec![0; copy.len()])
                .await
                .unwrap();
            replace_file(&fs, &file.copy_path, copy.clone().into())
                .await
                .unwrap();
            fs.fail_at(operation);
            let recovered = file.recover::<ClusterStatus>().await;
            fs.stop_failing();
            if is_crash {
                fs.crash();
            }
            assert_eq!(
                take_over(&fs).await.1.document,
                status("copy"),
                "{operation}"
            );
            if recovered.is_ok() {
                break;
            }
        }
    }
}

/// Go's TestProviderReloadKeepsDocumentUntilFileIsRewritten: a file that held a document, and is empty or
/// missing, is being written again. The error has [`Metadata`](crate::Metadata) keep the last document.
#[compio::test]
async fn test_provider_reload_keeps_document_until_file_is_rewritten() {
    let fs = SimFs::new();
    let file = file(&fs);
    file.store(&status("a"), &Version::Missing).await.unwrap();
    let version = file.load::<ClusterStatus>().await.unwrap().version;
    for (is_removed, id) in [(false, "b"), (true, "c")] {
        if is_removed {
            fs.remove(&file.path).await.unwrap();
        } else {
            fs.create(&file.path).await.unwrap();
        }
        let error = file.load::<ClusterStatus>().await.unwrap_err();
        assert!(
            matches!(error, MetadataError::DocumentGone(DocumentKind::Status)),
            "{error}"
        );
        // Nor is it stored over, as if there were none
        let error = file.store(&status("d"), &version).await.unwrap_err();
        assert!(
            matches!(error, MetadataError::DocumentGone(DocumentKind::Status)),
            "{error}"
        );

        file.overwrite(status(id).to_yaml().unwrap().into_bytes())
            .await
            .unwrap();
        assert_eq!(
            file.load::<ClusterStatus>().await.unwrap().document,
            status(id)
        );
    }
}

/// Go's TestProviderLoadPanicsOnUndecodableDocument: here it is an error, which neither serves the document
/// nor takes it for a missing one.
#[compio::test]
async fn test_provider_load_fails_on_undecodable_document() {
    let fs = SimFs::new();
    let file = file(&fs);
    for content in [
        b"instanceId: [unterminated".as_slice(),
        b"instanceId: \xff",
        b"\0\0\0\0",
    ] {
        file.overwrite(content.to_vec()).await.unwrap();
        let error = file.load::<ClusterStatus>().await.unwrap_err();
        let is_invalid = matches!(
            error,
            MetadataError::DocumentInvalid {
                kind: DocumentKind::Status,
                ..
            }
        );
        assert!(is_invalid, "{error}");
        let error = file
            .store(&status("a"), &Version::Missing)
            .await
            .unwrap_err();
        assert!(
            matches!(error, MetadataError::VersionOutdated(DocumentKind::Status)),
            "{error}"
        );
    }
    fs.create(&file.path).await.unwrap();
    let error = file.load::<ClusterStatus>().await.unwrap_err();
    assert!(
        matches!(error, MetadataError::DocumentGone(DocumentKind::Status)),
        "{error}"
    );
}

/// A cluster of Oxia 0.16 isn't taken for a new one, whose status would be stored over it: neither after a
/// store that was cut.
#[compio::test]
async fn test_status_of_oxia_0_16_is_refused() {
    let former = br#"{"clusterStatus":{"namespaces":{"default":{"replicationFactor":1,"shards":{"0":{"status":1,"term":3,"leader":{"public":"s1:6648","internal":"s1:6649"},"ensemble":[{"public":"s1:6648","internal":"s1:6649"}],"removedNodes":[],"pendingDeleteShardNodes":[],"int32HashRange":{"min":0,"max":4294967295}}}}},"shardIdGenerator":1,"serverIdx":0},"version":"2"}"#;
    let fs = SimFs::new();
    let file = file(&fs);
    file.overwrite(former.to_vec()).await.unwrap();
    replace_file(&fs, &file.copy_path, b"instanceId: a\n".to_vec())
        .await
        .unwrap();
    file.recover::<ClusterStatus>().await.unwrap();

    let error = file.load::<ClusterStatus>().await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "the Status isn't valid: it is of Oxia 0.16 or before, which wrote the status under the key clusterStatus"
    );
    assert_eq!(read_file(&fs, &file.path).await.unwrap().unwrap(), former);

    // What is under the key is a status of today
    let mut fields: serde_json::Map<_, _> = serde_json::from_slice(former).unwrap();
    let status = fields.remove("clusterStatus").unwrap().to_string();
    file.overwrite(status.into_bytes()).await.unwrap();
    let status = file.load::<ClusterStatus>().await.unwrap().document;
    assert_eq!(status.namespaces["default"].shards[&0].term, 3);
}
