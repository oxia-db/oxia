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

# Moves the unit tests of the Rust crates into the src/test/ tree of each crate
# (the rust-code skill, "Files and tests"). Run it from the root of the repository; it
# can be run again, and moves only what is still in the old layout.
#
# A code file src/<dir>/<name>.rs (or src/<dir>/mod.rs, src/lib.rs,
# src/main.rs) that declares `mod tests;` has its tests in <base>/tests.rs or
# <base>/tests/, where <base> is src/<dir>/<name> (src/<dir> for a mod.rs,
# src for lib.rs and main.rs). They move to the mirror of the module:
#   <base>/tests.rs   -> src/test/<module>.rs
#   <base>/tests/*.rs -> src/test/<module>/*.rs   (tests/mod.rs -> mod.rs)
# where <module> is <dir>/<name>, <dir> for a mod.rs, lib or main for the
# crate root. The declaration gains the #[path] that points there, relative to
# the directory of the code file, so the tests stay a child module of their
# code: the test paths, `super::` and the visibility don't change.
#
# Steps:
# 1. Collisions: a behaviour file of a split whose mirror would be the tests
#    of a submodule is renamed first (fixes below), with its ledger entries.
# 2. git mv each test module to its mirror, and add the #[path].
# 3. The paths of .github/scripts/rust/sim-ignore-allowlist.txt follow.
set -euo pipefail
test -f Cargo.toml && test -d crates || { echo "run from the root of the repository" >&2; exit 1; }

ledger=crates/oxia-compat/ledger.toml
sim_allow=.github/scripts/rust/sim-ignore-allowlist.txt

# Renames the behaviour module <old> of the split tests in <dir>/tests to <new>,
# with its declaration, its ledger entries (<ledger_prefix>::<old>::) and the
# sim allowlist.
rename_behaviour() {
  local dir=$1 old=$2 new=$3 ledger_prefix=$4
  [ -f "$dir/tests/$old.rs" ] || return 0
  git mv "$dir/tests/$old.rs" "$dir/tests/$new.rs"
  perl -0pi -e "s/^(\\s*(?:pub(?:\\([^)]*\\))?\\s+)?mod )$old;/\${1}$new;/m" "$dir/tests/mod.rs"
  perl -pi -e "s/\\bsuper::$old::/super::$new::/g" "$dir"/tests/*.rs
  perl -pi -e "s/\\Q$ledger_prefix\\E::$old::/$ledger_prefix::$new::/g" "$ledger"
  perl -pi -e "s#^\\Q$dir/tests/$old.rs\\E::#$dir/tests/$new.rs::#" "$sim_allow"
}

# 1. Collisions with the tests of a submodule: public_rpc_server::writes has
#    tests of its own, whose mirror is test/public_rpc_server/writes.rs.
rename_behaviour crates/oxia-dataserver/src/public_rpc_server writes write_calls \
  oxia_dataserver::public_rpc_server::tests

# 2. The moves.
moved=$(mktemp)
trap 'rm -f "$moved"' EXIT
git ls-files 'crates/*/src/*.rs' | grep -vE '/src/test/|/tests\.rs$|/tests/' | sort | while IFS= read -r host; do
  # A `mod tests;` with no #[path] on the line just above it
  line=$(awk '
    /^[[:space:]]*(pub(\([^)]*\))?[[:space:]]+)?mod tests;/ { if (prev !~ /#\[path/) { print NR; exit } }
    { prev = $0 }' "$host")
  [ -n "$line" ] || continue
  crate_src=${host%%/src/*}/src
  rel=${host#"$crate_src"/}
  name=$(basename "$rel" .rs)
  reldir=$(dirname "$rel"); [ "$reldir" = . ] && reldir=
  case $name in
    mod) base=$crate_src/$reldir; module=$reldir ;;
    lib | main) base=$crate_src; module=$name ;;
    *) base=$crate_src/${rel%.rs}; module=${rel%.rs} ;;
  esac
  ups=
  if [ -n "$reldir" ]; then
    ups=$(echo "$reldir" | awk -F/ '{ for (i = 1; i <= NF; i++) printf "../" }')
  fi
  if [ -d "$base/tests" ]; then
    target=$crate_src/test/$module
    [ ! -e "$target/mod.rs" ] || { echo "$host: $target/mod.rs exists" >&2; exit 1; }
    mkdir -p "$target"
    for f in "$base"/tests/*.rs; do
      dest=$target/$(basename "$f")
      [ ! -e "$dest" ] || { echo "$f: $dest exists (a collision, see step 1)" >&2; exit 1; }
      git mv "$f" "$dest"
      echo "$f $dest" >>"$moved"
    done
    rmdir "$base/tests"
    value=${ups}test/$module/mod.rs
  elif [ -f "$base/tests.rs" ]; then
    dest=$crate_src/test/$module.rs
    [ ! -e "$dest" ] || { echo "$host: $dest exists" >&2; exit 1; }
    mkdir -p "$(dirname "$dest")"
    git mv "$base/tests.rs" "$dest"
    echo "$base/tests.rs $dest" >>"$moved"
    value=${ups}test/$module.rs
  else
    echo "$host: declares mod tests but has neither $base/tests.rs nor $base/tests/" >&2
    exit 1
  fi
  # The directory beside a foo.rs held only its tests
  [ "$name" = mod ] || [ "$base" = "$crate_src" ] || rmdir "$base" 2>/dev/null || true
  perl -pi -e "if (\$. == $line) { /^(\\s*)/; \$_ = \"\$1#[path = \\\"$value\\\"]\\n\" . \$_ }" "$host"
done

# 3. The sim allowlist names test files by path.
if [ -s "$moved" ]; then
  while read -r from to; do
    perl -pi -e "s#^\\Q$from\\E::#$to::#" "$sim_allow"
  done <"$moved"
  { grep '^#' "$sim_allow" || true; grep -v '^#' "$sim_allow" | LC_ALL=C sort; } >"$sim_allow.new"
  mv "$sim_allow.new" "$sim_allow"
fi
echo "moved $(wc -l <"$moved") test files"
