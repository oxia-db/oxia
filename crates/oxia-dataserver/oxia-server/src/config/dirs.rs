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

//! Whether two directories of the configuration are the same.

use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::{env, fs, io};

use crate::error::DataServerError;

/// Whether `a` and `b` name the same directory, which may not exist yet, as Go's
/// `StorageOptions.Validate` compares them.
///
/// # Errors
///
/// [`DataServerError::ResolveDir`]: one is relative, and the current directory can't be read.
pub(super) fn is_same_dir(a: &Path, b: &Path) -> Result<bool, DataServerError> {
    let (a, b) = (resolve_dir(a)?, resolve_dir(b)?);
    // Different paths can still name the same directory, such as through
    // a symlink in a parent directory, or on a file system that ignores
    // the case
    Ok(a == b || is_same_file(&a, &b))
}

/// The absolute path of `dir`, or, when `dir` is a symlink, of its target, as
/// Go's `resolveDir`. The target might not exist yet, and still be the other
/// directory once the data server makes it.
fn resolve_dir(dir: &Path) -> Result<PathBuf, DataServerError> {
    let absolute = if dir.is_absolute() {
        clean(dir)
    } else {
        let cwd = current_dir().map_err(|source| DataServerError::ResolveDir {
            dir: dir.to_owned(),
            source,
        })?;
        clean(&cwd.join(dir))
    };
    match fs::read_link(&absolute) {
        // A relative target is relative to the symlink's directory, which an
        // absolute target replaces
        Ok(target) => Ok(clean(&absolute.with_file_name(target))),
        // Not a symlink
        Err(_) => Ok(absolute),
    }
}

/// The current directory, as Go's `os.Getwd`: `$PWD` when it names the current
/// directory, with the symlinks that the shell went through to it, else the
/// directory itself.
pub(super) fn current_dir() -> io::Result<PathBuf> {
    if let Some(pwd) = env::var_os("PWD").map(PathBuf::from)
        && pwd.is_absolute()
    {
        // As Go, which fails when the current directory can't be read
        let dot = fs::metadata(".")?;
        if fs::metadata(&pwd).is_ok_and(|pwd| (pwd.dev(), pwd.ino()) == (dot.dev(), dot.ino())) {
            return Ok(pwd);
        }
    }
    env::current_dir()
}

/// Cleans an absolute `path` as Go's `filepath.Clean` does: without its `.`,
/// which its components leave out already, and without each `..` and what it
/// goes up from, without following the symlinks.
fn clean(path: &Path) -> PathBuf {
    let mut clean = PathBuf::new();
    for component in path.components() {
        if component == Component::ParentDir {
            // The parent of the root is the root
            clean.pop();
        } else {
            clean.push(component);
        }
    }
    clean
}

/// Whether `a` and `b` are the same file, as Go's `os.SameFile` of what
/// `os.Stat` gives: not when either can't be read.
fn is_same_file(a: &Path, b: &Path) -> bool {
    match (fs::metadata(a), fs::metadata(b)) {
        (Ok(a), Ok(b)) => (a.dev(), a.ino()) == (b.dev(), b.ino()),
        _ => false,
    }
}
