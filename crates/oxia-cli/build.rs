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

//! Sets what `oxia-rs version` prints, as Go's build information does for `oxia
//! version`: the commit and its time from git, and the version from git too, unless
//! `OXIA_VERSION` sets it, as `-ldflags -X main.version` does. `unknown` for what is
//! missing.

use std::env;
use std::process::Command;

fn main() {
    let version = from_env("OXIA_VERSION").or_else(|| {
        git(&["describe", "--tags", "--always", "--match", "v*"])
            .map(|v| v.strip_prefix('v').map(str::to_owned).unwrap_or(v))
    });
    let commit = git(&["rev-parse", "HEAD"]);
    let commit_time = git(&[
        "show",
        "-s",
        "--format=%cd",
        "--date=format-local:%Y-%m-%dT%H:%M:%SZ",
        "HEAD",
    ]);
    let rustc = env::var("RUSTC").unwrap_or_else(|_| "rustc".to_owned());
    let rust_version = output(Command::new(rustc).arg("--version"))
        .and_then(|v| v.split_whitespace().nth(1).map(str::to_owned));

    for (name, value) in [
        ("OXIA_VERSION", version),
        ("OXIA_COMMIT", commit),
        ("OXIA_COMMIT_TIME", commit_time),
        ("OXIA_RUST_VERSION", rust_version),
    ] {
        let value = value.unwrap_or_else(|| "unknown".to_owned());
        println!("cargo:rustc-env={name}={value}");
    }

    for path in ["HEAD", "refs", "packed-refs"] {
        if let Some(path) = git(&["rev-parse", "--path-format=absolute", "--git-path", path]) {
            println!("cargo:rerun-if-changed={path}");
        }
    }
}

fn from_env(name: &str) -> Option<String> {
    println!("cargo:rerun-if-env-changed={name}");
    env::var(name).ok().filter(|v| !v.is_empty())
}

fn git(args: &[&str]) -> Option<String> {
    output(Command::new("git").args(args).env("TZ", "UTC"))
}

fn output(command: &mut Command) -> Option<String> {
    let out = command.output().ok().filter(|o| o.status.success())?;
    let out = String::from_utf8(out.stdout).ok()?;
    Some(out.trim().to_owned()).filter(|v| !v.is_empty())
}
