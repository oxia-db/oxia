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

//! The ledger names tests that exist: each `ported` path names a test function
//! in the file of its module, so a move that changes a test's path has to
//! update the ledger (CLAUDE.md, "Test paths").

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

#[test]
fn test_ledger_ported_paths_name_tests() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let roots = roots(&crates);
    let ledger = fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("ledger.toml"))
        .expect("the ledger is beside the manifest");
    let missing: Vec<&str> = ledger
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .filter_map(ported)
        .filter(|path| !names_a_test(&crates, &roots, path))
        .collect();
    assert!(
        missing.is_empty(),
        "ported paths that name no test: {missing:#?}"
    );
}

/// The path of a `ported` entry.
fn ported(line: &str) -> Option<&str> {
    let start = line.find("ported = \"")? + "ported = \"".len();
    let end = start + line[start..].find('"')?;
    Some(&line[start..end])
}

/// The source root of each crate name and binary name of the workspace.
fn roots(crates: &Path) -> HashMap<String, PathBuf> {
    let mut roots = HashMap::new();
    for entry in fs::read_dir(crates).expect("crates/ lists") {
        let dir = entry.expect("an entry of crates/").path();
        let Ok(manifest) = fs::read_to_string(dir.join("Cargo.toml")) else {
            continue;
        };
        for line in manifest.lines() {
            if let Some(name) = line
                .strip_prefix("name = \"")
                .and_then(|rest| rest.strip_suffix('"'))
            {
                roots.insert(name.replace('-', "_"), dir.join("src"));
            }
        }
    }
    roots
}

/// Whether `path` names a test function: `<crate>::<module>::..::<test>`, or
/// `<crate directory> <file>::<test>` for a test of a crate's tests/ directory.
fn names_a_test(crates: &Path, roots: &HashMap<String, PathBuf>, path: &str) -> bool {
    if let Some((dir, rest)) = path.split_once(' ') {
        let Some((file, test)) = rest.rsplit_once("::") else {
            return false;
        };
        return defines(&crates.join(dir).join(file), test);
    }
    let segments: Vec<&str> = path.split("::").collect();
    let (Some(root), Some((test, modules))) = (
        roots.get(segments[0]),
        segments[1..].split_last(),
    ) else {
        return false;
    };
    let module: PathBuf = modules.iter().collect();
    let files = if modules.is_empty() {
        vec![root.join("lib.rs"), root.join("main.rs")]
    } else {
        vec![
            root.join(&module).with_extension("rs"),
            root.join(&module).join("mod.rs"),
        ]
    };
    files.iter().any(|file| defines(file, test)) || defined_under(root, modules, test)
}

/// Whether a file of `root` whose path ends with the last modules of `modules`
/// defines `test`: a module declared with `#[path]` lives elsewhere than its
/// module path says, but its own submodules follow it.
fn defined_under(root: &Path, modules: &[&str], test: &str) -> bool {
    let mut files = Vec::new();
    collect(root, &mut files);
    (2..=modules.len()).rev().any(|last| {
        let tail: PathBuf = modules[modules.len() - last..].iter().collect();
        files.iter().any(|file| {
            (file.ends_with(tail.with_extension("rs")) || file.ends_with(tail.join("mod.rs")))
                && defines(file, test)
        })
    })
}

/// The `.rs` files under `dir`.
fn collect(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect(&path, files);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
}

/// Whether `file` defines the function `name`.
fn defines(file: &Path, name: &str) -> bool {
    fs::read_to_string(file).is_ok_and(|text| {
        text.contains(&format!("fn {name}(")) || text.contains(&format!("fn {name}<"))
    })
}
