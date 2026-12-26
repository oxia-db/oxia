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

use std::fs::Permissions;
use std::io::ErrorKind;
use std::iter;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::process::{Command, Output};

use super::*;

/// The cases of Go's `TestStorageOptionsRejectsSameWalAndDataDir`, and more.
#[test]
fn test_is_same_dir() {
    let root = TempDir::new("same-dir");
    let dir = root.0.join("data");
    let link = root.0.join("link");
    fs::create_dir(&dir).unwrap();
    symlink(&dir, &link).unwrap();
    fs::create_dir(dir.join("wal")).unwrap();
    fs::create_dir(dir.join("db")).unwrap();
    // Symlinks to directories that don't exist yet
    symlink("new-db", dir.join("new-wal")).unwrap();
    symlink("other", dir.join("other-wal")).unwrap();
    let spelled = PathBuf::from(format!("{}/./", dir.display()));
    let under_root = PathBuf::from(format!("/..{}", dir.display()));
    let cases = [
        ("same path", dir.clone(), dir.clone(), true),
        ("same path spelled differently", spelled, dir.clone(), true),
        (
            "relative and absolute path",
            relative(&dir),
            dir.clone(),
            true,
        ),
        ("symlink to the data dir", link.clone(), dir.clone(), true),
        (
            "symlink to the data dir before it is created",
            dir.join("new-wal"),
            dir.join("new-db"),
            true,
        ),
        (
            "symlink to another dir before it is created",
            dir.join("other-wal"),
            dir.join("new-db"),
            false,
        ),
        ("different dirs", dir.join("wal"), dir.join("db"), false),
        (
            "wal dir inside the data dir",
            dir.join("wal"),
            dir.clone(),
            false,
        ),
        // Not Go's
        ("a parent dir", dir.join("wal/.."), dir.clone(), true),
        (
            "relative dirs before they are created",
            PathBuf::from("oxia-config-missing/../oxia-config-new"),
            PathBuf::from("oxia-config-new"),
            true,
        ),
        ("the parent of the root", under_root, dir.clone(), true),
        (
            "symlink in a parent dir",
            link.join("db"),
            dir.join("db"),
            true,
        ),
    ];
    for (name, wal_dir, data_dir, same) in cases {
        assert_eq!(is_same_dir(&wal_dir, &data_dir).unwrap(), same, "{name}");
    }
}

/// The cases of Go's `TestStorageOptionsValidateUnresolvableDir`. It runs in
/// a process of its own, as it changes the current directory.
#[test]
fn test_is_same_dir_unresolvable_dir() {
    if env::var_os(CHILD).is_some() {
        // In the directory, which then can't be searched
        fs::set_permissions(".", Permissions::from_mode(0o000)).unwrap();
        let other = env::temp_dir();
        let cases = [
            ("relative wal dir", Path::new("wal"), other.as_path()),
            ("relative data dir", other.as_path(), Path::new("db")),
        ];
        for (name, wal_dir, data_dir) in cases {
            let error = is_same_dir(wal_dir, data_dir).unwrap_err();
            assert_eq!(error.source.kind(), ErrorKind::PermissionDenied, "{name}");
            let relative = if wal_dir.is_relative() {
                wal_dir
            } else {
                data_dir
            };
            let expected = format!("failed to resolve the directory {}: ", relative.display());
            assert!(error.to_string().starts_with(&expected), "{name}: {error}");
        }
        // Absolute directories don't need the current one
        assert!(!is_same_dir(&other.join("wal"), &other.join("db")).unwrap());
        return;
    }
    let dir = TempDir::new("unresolvable");
    let cwd = dir.0.join("unsearchable");
    fs::create_dir(&cwd).unwrap();

    // As Go's `t.Chdir`, which sets `$PWD`
    let output = child("test_is_same_dir_unresolvable_dir", "1", &cwd, &cwd);

    fs::set_permissions(&cwd, Permissions::from_mode(0o755)).unwrap();
    assert_passed(&output);
}

/// A relative directory is relative to `$PWD` when it names the current
/// directory, through a symlink too, as in Go, else to the current directory
/// itself. It runs in a process of its own, as it changes the current
/// directory.
#[test]
fn test_is_same_dir_resolves_relative_dirs_from_pwd() {
    if let Some(case) = env::var_os(CHILD) {
        let cwd = if case == "pwd" {
            PathBuf::from(env::var_os("PWD").unwrap())
        } else {
            env::current_dir().unwrap()
        };
        // Neither exists, for the paths alone to tell
        assert!(is_same_dir(Path::new("wal"), &cwd.join("wal")).unwrap());
        return;
    }
    let dir = TempDir::new("pwd");
    let real = dir.0.join("real");
    let link = dir.0.join("link");
    fs::create_dir(&real).unwrap();
    symlink(&real, &link).unwrap();
    let name = "test_is_same_dir_resolves_relative_dirs_from_pwd";

    // Through the symlink
    assert_passed(&child(name, "pwd", &link, &link));
    // Another directory, and a relative one
    assert_passed(&child(name, "cwd", &link, Path::new("/")));
    assert_passed(&child(name, "cwd", &link, Path::new(".")));
}

/// The variable that tells a test that it runs in a process of its own, and
/// which of its cases.
const CHILD: &str = "OXIA_TEST_CHILD";

/// Runs the case `case` of the test `name` in a process of its own, in `cwd`,
/// with `$PWD` set to `pwd`.
fn child(name: &str, case: &str, cwd: &Path, pwd: &Path) -> Output {
    let (_, module) = module_path!().split_once("::").unwrap();
    Command::new(env::current_exe().unwrap())
        .args([format!("{module}::{name}").as_str(), "--exact"])
        .env(CHILD, case)
        .env("PWD", pwd)
        .current_dir(cwd)
        .output()
        .unwrap()
}

/// Checks that the process of a test ran it, and that it passed.
fn assert_passed(output: &Output) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

/// `path`, relative to the current directory, as it is resolved.
fn relative(path: &Path) -> PathBuf {
    let cwd = current_dir().unwrap();
    // Up to the root, then down to the path
    let mut relative: PathBuf = iter::repeat_n("..", cwd.components().count() - 1).collect();
    relative.push(path.strip_prefix("/").unwrap());
    relative
}

/// A directory of the test, removed once dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = env::temp_dir().join(format!("oxia-dirs-{name}-{}", std::process::id()));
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
