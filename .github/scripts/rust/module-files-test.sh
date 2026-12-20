#!/usr/bin/env bash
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

# Tests module-files.sh on small layouts, each in its own scratch git
# repository: which modules may be foo.rs beside a foo/ directory, and that
# foo/tests/mod.rs holds declarations only.
#
#   .github/scripts/rust/module-files-test.sh
set -euo pipefail
script="$(cd "$(dirname "$0")" && pwd)/module-files.sh"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
failures=0

# layout NAME FILE... creates a repository with these files under
# crates/c/src, each holding a declaration, and prints its path.
layout() {
  local repo="$scratch/$1" f
  shift
  mkdir -p "$repo"
  git -C "$repo" init -q
  for f in "$@"; do
    mkdir -p "$(dirname "$repo/crates/c/src/$f")"
    echo 'mod x;' >"$repo/crates/c/src/$f"
  done
  echo "$repo"
}

# expect accept|reject NAME REPO checks the exit status of module-files.sh.
expect() {
  local want="$1" name="$2" repo="$3" got
  git -C "$repo" add -A
  if (cd "$repo" && bash "$script" >"$repo.out" 2>&1); then got=accept; else got=reject; fi
  if [ "$got" = "$want" ]; then
    echo "ok: $name"
  else
    echo "FAIL: $name: want $want, got $got"
    sed 's/^/  /' "$repo.out"
    failures=$((failures + 1))
  fi
}

repo="$(layout tests-file lib.rs foo.rs foo/tests.rs)"
expect accept 'foo.rs + foo/tests.rs' "$repo"

repo="$(layout tests-dir lib.rs foo.rs foo/tests/mod.rs foo/tests/fixtures.rs foo/tests/x.rs)"
expect accept 'foo.rs + foo/tests/{mod,fixtures,x}.rs' "$repo"

repo="$(layout submodule lib.rs foo.rs foo/bar.rs)"
expect reject 'foo.rs + foo/bar.rs' "$repo"

repo="$(layout submodule-and-tests-dir lib.rs foo.rs foo/bar.rs foo/tests/mod.rs)"
expect reject 'foo.rs + foo/bar.rs + foo/tests/mod.rs' "$repo"

repo="$(layout tests-dir-prefix lib.rs foo.rs foo/tests_helpers.rs)"
expect reject 'foo.rs + foo/tests_helpers.rs' "$repo"

repo="$(layout tests-mod-code lib.rs foo.rs foo/tests/mod.rs foo/tests/x.rs)"
echo 'fn helper() {}' >>"$repo/crates/c/src/foo/tests/mod.rs"
expect reject 'code in foo/tests/mod.rs' "$repo"

repo="$(layout mod-rs lib.rs foo/mod.rs foo/foo.rs foo/bar.rs)"
expect accept 'foo/mod.rs + foo/{foo,bar}.rs' "$repo"

[ "$failures" -eq 0 ]
