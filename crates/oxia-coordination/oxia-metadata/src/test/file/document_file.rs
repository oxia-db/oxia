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

use oxia_proto::io::oxia::proto::v1::ClusterStatus;
use roble::sim::SimFs;

use super::*;

const DIR: &str = "dir";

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
    next.recover().await.unwrap();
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
                let fs = SimFs::new();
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
        file.recover().await.unwrap();
        let loaded = file.load::<ClusterStatus>().await.unwrap();
        assert_eq!(loaded.document, status(id));
        assert_ne!(loaded.version, version);
        version = loaded.version;
    }
}

/// The copy of a store that was cut is the document while the file has the beginning of it only. Else the
/// store ended, or didn't begin, or someone else wrote the file since.
#[compio::test]
async fn test_recover() {
    const COPY: &str = "instanceId: copy\nshardIdGenerator: 5\n";
    let recovered = |content: Option<&'static str>| async move {
        let fs = SimFs::new();
        let file = file(&fs);
        let copy = COPY.as_bytes().to_vec();
        replace_file(&fs, &file.copy_path, copy).await.unwrap();
        if let Some(content) = content {
            let content = content.as_bytes().to_vec();
            replace_file(&fs, &file.path, content).await.unwrap();
        }
        file.recover().await.unwrap();
        assert_eq!(names(&fs).await, [Path::new("status")]);
        // Nothing is left to do
        file.recover().await.unwrap();
        let content = read_file(&fs, &file.path).await.unwrap().unwrap();
        String::from_utf8(content).unwrap()
    };
    for beginning in [None, Some(""), Some("instanceId: copy\n"), Some(COPY)] {
        assert_eq!(recovered(beginning).await, COPY, "{beginning:?}");
    }
    for other in [
        "instanceId: other\n",
        "instanceId: copy\nshardIdGenerator: 5\ndataServers: {}\n",
    ] {
        assert_eq!(recovered(Some(other)).await, other);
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
