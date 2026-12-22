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

# Checks that the tests that the simulated build skips can only get fewer
# (docs/rust/5-testing.md, "compio-sim"): every test ignored under the cfg,
# with `#[cfg_attr(compio_sim, ignore = "<reason>")]`, is listed with its
# reason in .github/scripts/rust/sim-ignore-allowlist.txt, one per line and
# sorted (LC_ALL=C), as `<file>::<test> <reason>`.
#
# The check fails when a test is ignored under the cfg and isn't listed with
# that reason, when a listed test is no longer ignored, or when the list is out
# of order; `--update` then drops the entries that no longer apply. It never
# adds one: a new ignore, or a new reason, is added to the list by hand, in
# review.
#
#   .github/scripts/rust/sim-ignores.sh            # check
#   .github/scripts/rust/sim-ignores.sh --update   # ratchet the list down
#
# No build needed: plain bash and POSIX awk, so it runs on Linux and macOS.
set -euo pipefail

update=0
case "${1:-}" in
  "") ;;
  --update) update=1 ;;
  *) echo "usage: $0 [--update]" >&2; exit 2 ;;
esac

cd "$(git rev-parse --show-toplevel)"
list=.github/scripts/rust/sim-ignore-allowlist.txt

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# The .rs files of crates/, tracked or not (minus the ignored ones), that exist.
git ls-files --cached --others --exclude-standard -- 'crates/*.rs' | sort -u |
  while IFS= read -r f; do
    if [ -f "$f" ]; then printf '%s\n' "$f"; fi
  done >"$work/files"

# The ignores of the files, as entries of the list: an attribute
# `#[cfg_attr(compio_sim, ignore ...)]`, on one line or several, then the
# function that it marks.
: >"$work/found"
if [ -s "$work/files" ]; then
  tr '\n' '\0' <"$work/files" | xargs -0 awk '
FNR == 1 { attr = ""; reason = ""; pending = 0 }
attr != "" || /#\[cfg_attr\(/ {
  attr = attr " " $0
  if ($0 !~ /\)\][[:space:]]*$/) { next }
  if (attr ~ /cfg_attr\([[:space:]]*compio_sim[[:space:]]*,[[:space:]]*ignore/) {
    pending = 1
    reason = attr
    if (reason ~ /ignore[[:space:]]*=[[:space:]]*"/) {
      sub(/.*ignore[[:space:]]*=[[:space:]]*"/, "", reason)
      sub(/"[[:space:]]*\)\][[:space:]]*$/, "", reason)
    } else {
      reason = "(no reason)"
    }
  }
  attr = ""
  next
}
pending && /^[[:space:]]*(pub(\([^)]*\))?[[:space:]]+)?(async[[:space:]]+)?fn[[:space:]]/ {
  name = $0
  sub(/.*fn[[:space:]]+/, "", name)
  sub(/[^A-Za-z0-9_].*/, "", name)
  print FILENAME "::" name " " reason
  pending = 0
}
' >"$work/found"
fi
LC_ALL=C sort "$work/found" >"$work/sorted"

status=0
fail() { echo "$1" >&2; status=1; }

# The entries of the list, without its comments, which must be sorted, once
# each, so that changes to different tests never touch the same lines.
grep -Ev '^[[:space:]]*(#|$)' "$list" >"$work/listed" || true
if ! LC_ALL=C sort -c -u "$work/listed" 2>/dev/null; then
  fail "$list: out of order or repeated: sort the entries (LC_ALL=C sort -u)"
fi

# New ignores, or new reasons, fail; --update never adds them.
LC_ALL=C comm -23 "$work/sorted" <(LC_ALL=C sort -u "$work/listed") >"$work/new"
while IFS= read -r entry; do
  fail "${entry%% *}: ignored under compio_sim (\"${entry#* }\") and not in $list: run it in the simulation, or add it to the list, with its reason, in review"
done <"$work/new"

# Entries that no longer apply: --update drops them.
LC_ALL=C comm -13 "$work/sorted" <(LC_ALL=C sort -u "$work/listed") >"$work/gone"
if [ "$update" = 1 ]; then
  # Keep the comments, and the entries that still apply.
  awk -v gone="$work/gone" '
BEGIN { while ((getline line < gone) > 0) { drop[line] = 1 } }
/^[[:space:]]*(#|$)/ || !($0 in drop) { print }
' "$list" >"$work/list"
  cp "$work/list" "$list"
else
  while IFS= read -r entry; do
    fail "${entry%% *}: in $list, but not ignored under compio_sim with this reason: remove it (--update does)"
  done <"$work/gone"
fi
exit "$status"
