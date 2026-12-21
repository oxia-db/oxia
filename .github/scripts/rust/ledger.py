#!/usr/bin/env python3
# Copyright 2026 The Oxia Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Checks the tests' ledger, tests/compat/ledger.toml (docs/rust/5-testing.md §2):

1. every Go test of a package that has a table in the ledger, at the baseline
   commit (`workspace.metadata.oxia` in Cargo.toml), has an entry in that
   table, or an `# Owed: <test>, ...` comment there;
2. every `ported` entry names a Rust test that one of the builds lists.

Usage: ledger.py BUILD...

Each BUILD is what `cargo test --no-run --message-format=json-render-diagnostics`
printed. The Rust tests are those that its test executables list with `--list`,
under their module path, wherever a `#[path]` attribute puts their file: as
`<crate>::<module path>::<test>` in a library or a binary, and as
`<package> <file>::<test>` in an integration test, e.g.
`oxia-cli tests/oxia_rs.rs::test_server_stops_on_sigterm`. A test can be in one
build only: some build on Linux alone, some under `--cfg compio_sim` alone, and
some outside it alone, so the normal and the simulated builds on Linux together
list them all.

The Go tests are the `func TestXxx(t *testing.T)` of the `_test.go` files in a
package's directory, read with git at the baseline, which a shallow clone
doesn't have.

It prints each problem, and exits 1 if there is any.
"""

import json
import os
import re
import subprocess
import sys

LEDGER = "crates/oxia-compat/ledger.toml"

TABLE = re.compile(r'\["([^"]+)"\]')
ENTRY = re.compile(r'(\w+) = \{ (ported|not_applicable) = "([^"\\]+)" \}')
OWED = re.compile(r"# Owed: (Test\w*)")
# As `go test` finds them: Test, then anything but a lowercase letter
GO_TEST = re.compile(r"func (Test(?![a-z])\w*)\(\w+ \*testing\.T\)")


def main():
    if len(sys.argv) < 2:
        sys.exit("usage: ledger.py BUILD...")
    builds = [os.path.abspath(build) for build in sys.argv[1:]]
    os.chdir(run("git", "rev-parse", "--show-toplevel").strip())
    metadata = json.loads(run("cargo", "metadata", "--no-deps", "--format-version", "1"))
    baseline = metadata["metadata"]["oxia"]["baseline"]
    tables, problems = read_ledger()
    go = go_tests(baseline)
    rust = rust_tests(builds, metadata)
    problems += unentered(tables, go) + unlisted(tables, rust)
    for problem in problems:
        print(problem)
    if problems:
        print(
            "Ledger out of date: give each Go test an entry, and each ported one the path of its Rust test, "
            "as `cargo test -- --list` names it."
        )
        sys.exit(1)
    entered = sum(len(go.get(package, ())) for package in tables)
    ported = sum(state == "ported" for table in tables.values() for _, state, _ in table["entries"].values())
    print(
        f"Ledger held: each of the {entered} Go tests at {baseline[:8]} has an entry or an # Owed comment, "
        f"and each of the {ported} ported is among the {len(rust)} Rust tests listed."
    )


def read_ledger():
    """The tables of the ledger by package, each with the line of its header,
    its entries by Go test as (line, state, value), and the Go tests of its
    `# Owed` comments; and a problem for each line that is none of these, nor
    blank, nor a comment, and for each table or entry given twice."""
    tables, problems, table = {}, [], None
    with open(LEDGER) as f:
        for number, line in enumerate(f, 1):
            line = line.strip()
            where = f"{LEDGER}:{number}"
            if header := TABLE.fullmatch(line):
                if header.group(1) in tables:
                    problems.append(f"{where}: a second table for {header.group(1)}")
                table = tables.setdefault(header.group(1), {"line": number, "entries": {}, "owed": set()})
            elif owed := OWED.match(line):
                if table is not None:
                    table["owed"].add(owed.group(1))
            elif (entry := ENTRY.fullmatch(line)) and table is not None:
                test, state, value = entry.groups()
                if test in table["entries"]:
                    problems.append(f"{where}: a second entry for {test}")
                table["entries"][test] = (number, state, value)
            elif line and not line.startswith("#"):
                problems.append(f"{where}: not a table, a test's entry in a table, or a comment")
    return tables, problems


def go_tests(baseline):
    """The Go tests at `baseline`, by the directory of their package."""
    if subprocess.run(["git", "cat-file", "-e", f"{baseline}^{{commit}}"], capture_output=True).returncode:
        sys.exit(f"The baseline {baseline} is not in this repository: fetch it, e.g. clone with the history.")
    found = run("git", "grep", "--no-line-number", "--no-column", "-E", "^func Test", baseline, "--", "*_test.go")
    tests = {}
    for line in found.splitlines():
        _, path, code = line.split(":", 2)
        if test := GO_TEST.match(code):
            tests.setdefault(os.path.dirname(path), set()).add(test.group(1))
    return tests


def rust_tests(builds, metadata):
    """The paths of the tests that the test executables of `builds` list."""
    packages = {package["manifest_path"]: package["name"] for package in metadata["packages"]}
    tests = set()
    for build in builds:
        with open(build) as f:
            for line in f:
                message = json.loads(line)
                if message["reason"] != "compiler-artifact" or not message["profile"]["test"]:
                    continue
                if not (executable := message["executable"]):
                    continue
                target = message["target"]
                if "test" in target["kind"]:
                    manifest = message["manifest_path"]
                    file = os.path.relpath(target["src_path"], os.path.dirname(manifest))
                    prefix = f"{packages[manifest]} {file}::"
                else:
                    prefix = target["name"].replace("-", "_") + "::"
                for listed in run(executable, "--list", "--format", "terse").splitlines():
                    if listed.endswith(": test"):
                        tests.add(prefix + listed[: -len(": test")])
    return tests


def unentered(tables, go):
    """A problem for each Go test of a package of `tables` that has neither an
    entry nor an `# Owed` comment."""
    return [
        f'{LEDGER}:{table["line"]}: ["{package}"] has no entry for {test}'
        for package, table in tables.items()
        for test in sorted(go.get(package, set()) - table["entries"].keys() - table["owed"])
    ]


def unlisted(tables, rust):
    """A problem for each `ported` entry whose Rust test no build lists."""
    return [
        f"{LEDGER}:{number}: {test} is ported to {path}, which no build lists"
        for table in tables.values()
        for test, (number, state, path) in table["entries"].items()
        if state == "ported" and path not in rust
    ]


def run(*command):
    """The standard output of `command`, which must succeed."""
    return subprocess.run(command, capture_output=True, text=True, check=True).stdout


if __name__ == "__main__":
    main()
