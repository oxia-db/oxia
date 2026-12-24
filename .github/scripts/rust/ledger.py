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

"""Checks that the tests' ledger, crates/oxia-test/oxia-compat/ledger.toml
(docs/rust/5-testing.md §2), has the Go tests of the baseline: each test of a
package that has a table there, at the baseline commit
(`workspace.metadata.oxia` in Cargo.toml), has an entry in that table, or an
`# Owed: <test>, ...` comment in its place. That each `ported` entry names a
Rust test that exists is a test of oxia-compat, src/test/lib/ledger.rs.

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

LEDGER = "crates/oxia-test/oxia-compat/ledger.toml"

TABLE = re.compile(r'\["([^"]+)"\]')
ENTRY = re.compile(r'(\w+) = \{ (?:ported|not_applicable) = "(?:[^"\\]|\\.)+" \}')
OWED = re.compile(r"# Owed: (Test\w*)")
# As `go test` finds them: Test, then anything but a lowercase letter
GO_TEST = re.compile(r"func (Test(?![a-z])\w*)\(\w+ \*testing\.T\)")


def main():
    os.chdir(run("git", "rev-parse", "--show-toplevel").strip())
    metadata = json.loads(run("cargo", "metadata", "--no-deps", "--format-version", "1"))
    baseline = metadata["metadata"]["oxia"]["baseline"]
    tables, problems = read_ledger()
    go = go_tests(baseline)
    problems += unentered(tables, go)
    for problem in problems:
        print(problem)
    if problems:
        print("Ledger out of date: give each Go test an entry in its package's table, or an `# Owed` comment.")
        sys.exit(1)
    entered = sum(len(go.get(package, ())) for package in tables)
    print(f"Ledger held: each of the {entered} Go tests at {baseline[:8]} has an entry or an # Owed comment.")


def read_ledger():
    """The tables of the ledger by package, each with the line of its header, and
    the Go tests of its entries and of its `# Owed` comments; and a problem for
    each line that is none of these, nor blank, nor a comment, and for each table
    or entry given twice."""
    tables, problems, table = {}, [], None
    with open(LEDGER) as f:
        for number, line in enumerate(f, 1):
            line = line.strip()
            where = f"{LEDGER}:{number}"
            if header := TABLE.fullmatch(line):
                if header.group(1) in tables:
                    problems.append(f"{where}: a second table for {header.group(1)}")
                table = tables.setdefault(header.group(1), {"line": number, "entries": set(), "owed": set()})
            elif owed := OWED.match(line):
                if table is not None:
                    table["owed"].add(owed.group(1))
            elif (entry := ENTRY.fullmatch(line)) and table is not None:
                if entry.group(1) in table["entries"]:
                    problems.append(f"{where}: a second entry for {entry.group(1)}")
                table["entries"].add(entry.group(1))
            elif line and not line.startswith("#"):
                problems.append(f"{where}: not a table, a test's entry in a table, or a comment")
    return tables, problems


def go_tests(baseline):
    """The Go tests at `baseline`, by the directory of their package."""
    if subprocess.run(["git", "cat-file", "-e", f"{baseline}^{{commit}}"], capture_output=True).returncode:
        sys.exit(f"The baseline {baseline} is not in this clone: fetch it, or clone with the history.")
    found = run("git", "grep", "--no-line-number", "--no-column", "-E", "^func Test", baseline, "--", "*_test.go")
    tests = {}
    for line in found.splitlines():
        _, path, code = line.split(":", 2)
        if test := GO_TEST.match(code):
            tests.setdefault(os.path.dirname(path), set()).add(test.group(1))
    return tests


def unentered(tables, go):
    """A problem for each Go test of a package of `tables` that has neither an
    entry nor an `# Owed` comment."""
    return [
        f'{LEDGER}:{table["line"]}: ["{package}"] has no entry for {test}'
        for package, table in tables.items()
        for test in sorted(go.get(package, set()) - table["entries"] - table["owed"])
    ]


def run(*command):
    """The standard output of `command`, which must succeed."""
    return subprocess.run(command, capture_output=True, text=True, check=True).stdout


if __name__ == "__main__":
    main()
