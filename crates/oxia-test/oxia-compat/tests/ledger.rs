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
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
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
    for dir in crate_dirs(crates) {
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

/// The directories of the crates under `dir`, at any depth: a crate may be in a
/// grouping directory of crates/ (oxia-dataserver, oxia-share, oxia-test, and
/// oxia-dataserver/oxia-dsdp).
fn crate_dirs(dir: &Path) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return dirs;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        if !path.is_dir()
            || ["src", "tests", "examples", "testdata", "target"]
                .contains(&name.to_str().unwrap_or(""))
        {
            continue;
        }
        if path.join("Cargo.toml").exists() {
            dirs.push(path.clone());
        }
        dirs.extend(crate_dirs(&path));
    }
    dirs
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
    let (Some(root), Some((test, modules))) = (roots.get(segments[0]), segments[1..].split_last())
    else {
        return false;
    };
    [root.join("lib.rs"), root.join("main.rs")]
        .iter()
        .filter_map(|file| module_file(file, modules))
        .any(|file| defines(&file, test))
}

/// The file of the module `modules` under the crate root `root_file`, found by
/// following the `mod` declarations, as rustc does: a `#[path]` on the line
/// above one is relative to the directory of the declaring file, and a module
/// in a mod-rs file (lib.rs, main.rs, mod.rs, or a file loaded by `#[path]`)
/// is beside it, in a directory named after a non-mod-rs file otherwise. The
/// unit tests are reached this way, through the `#[path]` that puts them under
/// src/test/ (CLAUDE.md, "Files and tests").
fn module_file(root_file: &Path, modules: &[&str]) -> Option<PathBuf> {
    let mut file = root_file.to_path_buf();
    let mut mod_rs = true;
    for module in modules {
        let text = fs::read_to_string(&file).ok()?;
        let dir = file.parent()?.to_path_buf();
        let lines: Vec<&str> = text.lines().collect();
        let declaration = lines.iter().position(|line| declares(line, module))?;
        let path = declaration
            .checked_sub(1)
            .and_then(|above| path_attribute(lines[above]));
        file = if let Some(path) = path {
            mod_rs = true;
            dir.join(path)
        } else {
            let base = if mod_rs {
                dir
            } else {
                dir.join(file.file_stem()?)
            };
            let flat = base.join(module).with_extension("rs");
            mod_rs = !flat.exists();
            if mod_rs {
                base.join(module).join("mod.rs")
            } else {
                flat
            }
        };
    }
    Some(file)
}

/// Whether `line` declares the module `name` in a file of its own: `mod name;`,
/// with any visibility.
fn declares(line: &str, name: &str) -> bool {
    let line = line.trim_start();
    let line = match line.strip_prefix("pub") {
        Some(rest) if rest.starts_with('(') => rest.split_once(')').map_or(rest, |(_, r)| r),
        Some(rest) => rest,
        None => line,
    };
    line.trim_start() == format!("mod {name};")
}

/// The value of a `#[path = ".."]` attribute on `line`.
fn path_attribute(line: &str) -> Option<&str> {
    line.trim().strip_prefix("#[path = \"")?.strip_suffix("\"]")
}

/// Whether `file` defines the function `name`.
fn defines(file: &Path, name: &str) -> bool {
    fs::read_to_string(file).is_ok_and(|text| {
        text.contains(&format!("fn {name}(")) || text.contains(&format!("fn {name}<"))
    })
}
