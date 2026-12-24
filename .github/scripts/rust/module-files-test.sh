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
# repository: which modules may be foo.rs beside a foo/ directory, that a
# mod.rs holds declarations only, and where the tests are (src/test/).
#
#   .github/scripts/rust/module-files-test.sh
set -euo pipefail
script="$(cd "$(dirname "$0")" && pwd)/module-files.sh"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
failures=0

# layout NAME FILE[=CONTENT]... creates a repository with the crate crates/c,
# with these files under its src/, each holding CONTENT (by default a
# declaration), and prints its path.
layout() {
  local repo="$scratch/$1" arg f content
  shift
  mkdir -p "$repo"
  git -C "$repo" init -q
  mkdir -p "$repo/crates/c"
  touch "$repo/crates/c/Cargo.toml"
  for arg in "$@"; do
    f="${arg%%=*}"
    content='mod x;'
    [ "$arg" = "$f" ] || content="${arg#*=}"
    mkdir -p "$(dirname "$repo/crates/c/src/$f")"
    printf '%b\n' "$content" >"$repo/crates/c/src/$f"
  done
  echo "$repo"
}

# beside REPO FILE=CONTENT... adds files beside src/, at the root of the crate.
beside() {
  local repo="$1" arg f
  shift
  for arg in "$@"; do
    f="${arg%%=*}"
    mkdir -p "$(dirname "$repo/crates/c/$f")"
    printf "%b\n" "${arg#*=}" >"$repo/crates/c/$f"
  done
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

tests() { printf '#[cfg(test)]\\n#[path = "%s"]\\nmod tests;' "$1"; }
code='fn f() {}'

repo="$(layout submodule lib.rs foo.rs foo/bar.rs)"
expect reject 'foo.rs + foo/bar.rs' "$repo"

repo="$(layout mod-rs lib.rs foo/mod.rs foo/foo.rs="$code" foo/bar.rs="$code")"
expect accept 'foo/mod.rs + foo/{foo,bar}.rs' "$repo"

repo="$(layout tests-file "lib.rs=mod foo;" "foo.rs=$(tests test/foo.rs)" "test/foo.rs=$code")"
expect accept 'foo.rs + test/foo.rs' "$repo"

repo="$(layout tests-split "lib.rs=mod foo;" "foo.rs=$(tests test/foo/mod.rs)" \
  "test/foo/mod.rs=mod fixtures;\nmod x;" "test/foo/fixtures.rs=$code" "test/foo/x.rs=$code")"
expect accept 'foo.rs + test/foo/{mod,fixtures,x}.rs' "$repo"

repo="$(layout tests-nested "lib.rs=mod a;" a/mod.rs="mod foo;\n$(tests ../test/a.rs)" \
  "a/foo.rs=$(tests ../test/a/foo.rs)" "test/a.rs=$code" "test/a/foo.rs=$code")"
expect accept 'a/mod.rs + a/foo.rs + test/a.rs + test/a/foo.rs' "$repo"

repo="$(layout tests-root "lib.rs=$(tests test/lib.rs)" "test/lib.rs=$code")"
expect accept 'lib.rs + test/lib.rs' "$repo"

repo="$(layout tests-old-file lib.rs "foo.rs=#[cfg(test)]\nmod tests;" "foo/tests.rs=$code")"
expect reject 'foo.rs + foo/tests.rs (the old layout)' "$repo"

repo="$(layout tests-old-dir lib.rs "foo.rs=#[cfg(test)]\nmod tests;" foo/tests/mod.rs "foo/tests/x.rs=$code")"
expect reject 'foo.rs + foo/tests/ (the old layout)' "$repo"

repo="$(layout tests-wrong-path "lib.rs=mod a;" a/mod.rs="mod foo;" \
  "a/foo.rs=$(tests test/a/foo.rs)" "test/a/foo.rs=$code")"
expect reject 'a/foo.rs with a #[path] that misses ../' "$repo"

repo="$(layout tests-missing "lib.rs=mod foo;" "foo.rs=$(tests test/foo.rs)")"
expect reject '#[path] to a file that is not there' "$repo"

repo="$(layout tests-orphan "lib.rs=mod foo;" "foo.rs=$(tests test/foo.rs)" "test/foo.rs=$code" \
  "test/bar.rs=$code")"
expect reject 'test/bar.rs that nothing declares' "$repo"

repo="$(layout tests-split-orphan "lib.rs=mod foo;" "foo.rs=$(tests test/foo/mod.rs)" \
  "test/foo/mod.rs=mod x;" "test/foo/x.rs=$code" "test/foo/y.rs=$code")"
expect reject 'test/foo/y.rs that the split does not declare' "$repo"

repo="$(layout tests-collision "lib.rs=mod a;" a/mod.rs="mod b;\n$(tests ../test/a/mod.rs)" \
  "a/b.rs=$(tests ../test/a/b.rs)" "test/a/mod.rs=mod b;" "test/a/b.rs=$code")"
expect reject 'test/a/b.rs both the tests of a::b and a file of the split of a' "$repo"

repo="$(layout tests-mod-code "lib.rs=mod foo;" "foo.rs=$(tests test/foo/mod.rs)" \
  "test/foo/mod.rs=mod x;\nfn helper() {}" "test/foo/x.rs=$code")"
expect reject 'code in test/foo/mod.rs' "$repo"

repo="$(layout root-build lib.rs)"
beside "$repo" "build.rs=$code" "testdata/a.json={}"
expect accept "build.rs + testdata/ beside src/" "$repo"

repo="$(layout root-bin-test lib.rs)"
beside "$repo" "tests/bin.rs=fn f() { env!(\"CARGO_BIN_EXE_c\"); }"
expect accept "tests/bin.rs that runs the binary" "$repo"

repo="$(layout root-test lib.rs)"
beside "$repo" "tests/it.rs=$code"
expect reject "tests/it.rs that does not run the binary" "$repo"

repo="$(layout root-test-nested lib.rs)"
beside "$repo" "tests/sub/bin.rs=fn f() { env!(\"CARGO_BIN_EXE_c\"); }"
expect reject "tests/sub/bin.rs below tests/" "$repo"

repo="$(layout root-example lib.rs)"
beside "$repo" "examples/x.rs=$code"
expect reject "examples/ beside src/" "$repo"

[ "$failures" -eq 0 ]
