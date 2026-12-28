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

# Checks the layout of the Rust source files (the rust-code skill, "Files and
# tests"):
#
# - a code file has at most 500 lines, and a test file at most 800: a file
#   under crates/*/src/test/, or a Cargo integration test under
#   crates/*/tests/. The src/lib.rs of a crate has no limit: it holds
#   declarations only (module-files.sh), so its length is the docs of the API;
# - the tests are in test files: a code file has no #[test];
# - crates/*/src holds .rs files only: test data goes in crates/*/testdata.
#
# A crate is crates/<crate>, or in a grouping directory: crates/oxia-coord/<crate>,
# crates/oxia-dataserver/<crate>,
# crates/oxia-share/<crate> or crates/oxia-test/<crate>.
#
# The files that predate the limits are listed, one per line and sorted by
# path, in .github/scripts/rust/file-size-allowlist.txt, with their current
# number of lines, and in .github/scripts/rust/inline-tests-allowlist.txt. A
# listed file may shrink, never grow, and leaves the list once it fits. The
# check fails when a listed file
# grows, shrinks without its number following, fits, or no longer exists, or
# when a list is out of order; `--update` then lowers the numbers and drops the
# files that fit. It never raises a number or adds a file.
#
#   .github/scripts/rust/source-files.sh            # check
#   .github/scripts/rust/source-files.sh --update   # ratchet the lists down
#
# Counts lines as `wc -l` does. No build needed: plain bash and POSIX awk, so
# it runs on Linux and macOS.
set -euo pipefail

readonly CODE_LIMIT=500
readonly TEST_LIMIT=800

update=0
case "${1:-}" in
  "") ;;
  --update) update=1 ;;
  *) echo "usage: $0 [--update]" >&2; exit 2 ;;
esac

cd "$(git rev-parse --show-toplevel)"
oversized=.github/scripts/rust/file-size-allowlist.txt
inline=.github/scripts/rust/inline-tests-allowlist.txt

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# The files of crates/, tracked or not (minus the ignored ones), that exist.
git ls-files --cached --others --exclude-standard -- crates | sort -u |
  while IFS= read -r f; do
    if [ -f "$f" ]; then printf '%s\n' "$f"; fi
  done >"$work/files"

status=0

# Only .rs files under crates/*/src.
if grep -E '^crates/(oxia-coord/|oxia-dataserver/|oxia-share/|oxia-test/)?[^/]+/src/' "$work/files" | grep -Ev '\.rs$' >"$work/data"; then
  while IFS= read -r f; do
    echo "$f: not a .rs file under src/; move test data to crates/<crate>/testdata/<module path>/" >&2
  done <"$work/data"
  status=1
fi

# The number of lines of each .rs file, and the files with a #[test].
grep -E '\.rs$' "$work/files" >"$work/rs" || true
: >"$work/lines"
: >"$work/tests"
if [ -s "$work/rs" ]; then
  tr '\n' '\0' <"$work/rs" | xargs -0 wc -l | awk '$2 != "total"' >"$work/lines"
  tr '\n' '\0' <"$work/rs" |
    xargs -0 grep -El '^[[:space:]]*#\[([a-z_]+::)*test\]' >"$work/tests" || true
fi

# The lists are read first; with --update, the awk program writes their new
# contents to $work/oversized and $work/inline.
: >"$work/oversized"
: >"$work/inline"
LC_ALL=C awk \
  -v code_limit="$CODE_LIMIT" -v test_limit="$TEST_LIMIT" -v update="$update" \
  -v oversized="$oversized" -v inline="$inline" \
  -v new_oversized="$work/oversized" -v new_inline="$work/inline" '
function is_test(f) { return f ~ /^crates\/(oxia-coord\/|oxia-dataserver\/|oxia-share\/|oxia-test\/)?[^\/]+\/(src\/test|tests)\// }
function is_root(f) { return f ~ /^crates\/(oxia-coord\/|oxia-dataserver\/|oxia-share\/|oxia-test\/)?[^\/]+\/src\/lib\.rs$/ }
function limit(f) { return is_test(f) ? test_limit : is_root(f) ? lines[f] : code_limit }
function entry(line) { return line !~ /^[[:space:]]*(#|$)/ }
function fail(msg) { print msg > "/dev/stderr"; status = 1 }
# The entries of a list are sorted by path, once each, so that changes to
# different files never touch the same lines.
function sorted(list, f) {
  if (f <= previous[list]) { fail(list ": " f " is out of order or repeated: sort the entries by path") }
  previous[list] = f
}
FILENAME == oversized {
  olines[++on] = $0
  if (entry($0)) { sorted(oversized, $1); listed[$1] = $2 }
  next
}
FILENAME == inline {
  ilines[++in_] = $0
  if (entry($0)) { sorted(inline, $1); listed_inline[$1] = 1 }
  next
}
FILENAME ~ /\/lines$/ { lines[$2] = $1; next }
FILENAME ~ /\/tests$/ { if (!is_test($0)) { has_tests[$0] = 1 }; next }
END {
  for (f in lines) {
    n = lines[f]; lim = limit(f)
    if (f in listed) {
      max = listed[f]
      if (n > max) {
        fail(f ": " n " lines, more than the " max " that " oversized " allows; split it (the limit is " lim ")")
      } else if (!update && n <= lim) {
        fail(f ": " n " lines, within the limit of " lim ": remove it from " oversized " (--update does)")
      } else if (!update && n < max) {
        fail(f ": " n " lines, fewer than its " max " in " oversized ": lower the number (--update does)")
      }
    } else if (n > lim) {
      fail(f ": " n " lines, over the limit of " lim "; split it")
    }
    if ((f in has_tests) && !(f in listed_inline)) {
      fail(f ": has a #[test]; move the tests to src/test/, the mirror of its module")
    }
  }
  if (!update) {
    for (f in listed) {
      if (!(f in lines)) { fail(f ": in " oversized ", but no such file: remove it (--update does)") }
    }
    for (f in listed_inline) {
      if (!(f in has_tests)) { fail(f ": in " inline ", but it has no #[test]: remove it (--update does)") }
    }
    exit status
  }
  # --update: lower the numbers and drop the entries that no longer apply,
  # keeping the comments; the files that grew are left to fail above.
  for (i = 1; i <= on; i++) {
    line = olines[i]
    if (!entry(line)) { print line > new_oversized; continue }
    split(line, part, " "); f = part[1]; max = part[2]
    if (!(f in lines) || lines[f] <= limit(f)) { continue }
    if (lines[f] < max) { max = lines[f] }
    print f " " max > new_oversized
  }
  for (i = 1; i <= in_; i++) {
    line = ilines[i]
    if (!entry(line) || (line in has_tests)) { print line > new_inline }
  }
  exit status
}
' "$oversized" "$inline" "$work/lines" "$work/tests" || status=1

if [ "$update" = 1 ]; then
  cp "$work/oversized" "$oversized"
  cp "$work/inline" "$inline"
fi
exit "$status"
