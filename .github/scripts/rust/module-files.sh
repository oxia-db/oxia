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

# Checks that every lib.rs and mod.rs under crates/*/src holds declarations
# only (CLAUDE.md, "Module files"): docs, attributes, `mod` and `use` lines,
# trait definitions, type aliases and macro invocations. It prints file:line
# for each `impl`, `fn`, `struct`, `enum`, `union`, `static`, `const`,
# `macro_rules!` or `thread_local!` at item level (outside a trait body;
# inline `mod { .. }` bodies included) and exits 1 if there is any.
#
#   .github/scripts/rust/module-files.sh            # every module file
#   .github/scripts/rust/module-files.sh FILE...    # just these
#
# Ported from grpc-compio's scripts/dev/module-files.sh. No build needed:
# plain bash and POSIX awk, so it runs on Linux and macOS.
set -euo pipefail
status=0
cd "$(git rev-parse --show-toplevel)"

if [ "$#" -gt 0 ]; then
  files=("$@")
else
  files=()
  while IFS= read -r f; do
    files+=("$f")
  done < <(git ls-files 'crates/*/src/*lib.rs' 'crates/*/src/*mod.rs' | grep -E '/(lib|mod)\.rs$' | grep -vE '/src/test/(.*/)?lib\.rs$' | sort)
fi
[ "${#files[@]}" -gt 0 ] || exit 0

LC_ALL=C awk '
# Blanks comments, strings and char literals out of one line, carrying block
# comment and raw string state across lines.
function clean(s,    out, i, n, c, d, j, h) {
  out = ""; n = length(s); i = 1
  while (i <= n) {
    c = substr(s, i, 1); d = substr(s, i + 1, 1)
    if (incomment > 0) {
      if (c == "*" && d == "/") { incomment--; i += 2; continue }
      if (c == "/" && d == "*") { incomment++; i += 2; continue }
      i++; continue
    }
    if (instring) {
      if (rawhashes < 0) {
        if (c == "\\") { i += 2; continue }
        if (c == "\"") { instring = 0; i++; out = out "\"\""; continue }
      } else if (c == "\"" && substr(s, i + 1, rawhashes) == hashes(rawhashes)) {
        instring = 0; i += 1 + rawhashes; out = out "\"\""; continue
      }
      i++; continue
    }
    if (c == "/" && d == "/") break
    if (c == "/" && d == "*") { incomment = 1; i += 2; continue }
    if (c == "\"") { instring = 1; rawhashes = -1; i++; continue }
    if ((c == "r" || (c == "b" && d == "r")) && (i == 1 || substr(s, i - 1, 1) !~ /[A-Za-z0-9_]/)) {
      j = i + (c == "b" ? 2 : 1); h = 0
      while (substr(s, j, 1) == "#") { h++; j++ }
      if (substr(s, j, 1) == "\"") { instring = 1; rawhashes = h; i = j + 1; continue }
    }
    if (c == "'\''") {
      if (d == "\\") {
        j = i + 2; while (j <= n && substr(s, j, 1) != "'\''") j++
        i = j + 1; out = out " "; continue
      }
      if (substr(s, i + 2, 1) == "'\''" || d > "\177") {
        j = i + 2; while (j <= n && substr(s, j, 1) != "'\''") j++
        i = j + 1; out = out " "; continue
      }
      i++; out = out " "; continue  # a lifetime
    }
    out = out c; i++
  }
  return out
}
function hashes(k,    r) { r = ""; while (k-- > 0) r = r "#"; return r }
function reset_item() { first = ""; kind = "" }

FNR == 1 { incomment = 0; instring = 0; depth = 0; nonmod = 0; paren = 0; reset_item() }
{
  line = clean($0)
  n = length(line); i = 1
  while (i <= n) {
    c = substr(line, i, 1)
    if (c ~ /[A-Za-z_]/) {
      j = i; while (j <= n && substr(line, j, 1) ~ /[A-Za-z0-9_]/) j++
      w = substr(line, i, j - i)
      # A raw identifier (r#impl) is a name, not a keyword.
      if (i > 2 && substr(line, i - 2, 2) == "r#") w = "_"
      i = j
      if (nonmod == 0 && paren == 0 && first == "" && w !~ /^(pub|unsafe|async|extern|default|auto)$/) {
        first = w
        if (w ~ /^(impl|fn|struct|enum|union|static|const|macro_rules|thread_local)$/) {
          printf "%s:%d: `%s` in a module file; move it to its own file\n", FILENAME, FNR, w
          bad++
        }
        kind = (w == "mod" ? "mod" : (w == "trait" ? "trait" : "other"))
      }
      continue
    }
    if (c == "(" || c == "[") paren++
    else if (c == ")" || c == "]") { if (paren > 0) paren-- }
    else if (c == "{") {
      depth++
      if (nonmod == 0 && paren == 0 && kind == "mod") { stack[depth] = "mod"; reset_item() }
      else { stack[depth] = "other"; nonmod++ }
    } else if (c == "}") {
      if (depth > 0) {
        if (stack[depth] != "mod") nonmod--
        depth--
      }
      if (nonmod == 0) { reset_item(); paren = 0 }
    } else if (c == ";" && nonmod == 0 && paren == 0) reset_item()
    i++
  }
}
END { exit(bad > 0) }
' "${files[@]}" || status=1

# The rest checks the layout of the whole tree, so only without arguments.
[ "$#" -eq 0 ] || exit "$status"

# A module with submodules is foo/mod.rs, not foo.rs beside foo/. Under
# src/test/, foo.rs beside foo/ is the mirror of the modules (below).
while IFS= read -r f; do
  dir="${f%.rs}"
  if [ -n "$(git ls-files "$dir/")" ]; then
    echo "$f: a module with submodules; move it to $dir/mod.rs"
    status=1
  fi
done < <(git ls-files 'crates/*/src/*.rs' | grep -v '/src/test/' | grep -vE '/(lib|main|mod)\.rs$')

# The unit tests are in src/test/, the mirror of the modules (CLAUDE.md,
# "Files and tests"): a code file src/<m>.rs, src/<m>/mod.rs, or src/lib.rs
# and src/main.rs (<m> = lib, main) declares its tests as
#   #[path = "<one ../ per directory below src/>test/<m>.rs"] mod tests;
# or, split, test/<m>/mod.rs, with the files of the split beside it. The
# tests stay a child of their module, so they keep its private items.
# Checks that:
# 1. the code tree has no tests.rs and no tests/ directory;
# 2. each `mod tests;` of a code file has the #[path] of its mirror, on the
#    line just above it, and the file exists;
# 3. each file under src/test/ is a mirror, or a file of a split, declared by
#    the mod.rs of its directory: rustc skips a file that nothing declares, so
#    its tests would never run;
# 4. no file is both: the file of a split named after a submodule that has
#    tests of its own.
git ls-files 'crates/*/src/*.rs' | grep -v '/src/test/' | grep -E '/tests(\.rs|/)' |
  while IFS= read -r f; do
    echo "$f: tests outside src/test/; move them to the mirror of their module (scripts/test-layout/move.sh)"
  done | grep . && status=1

# The root of a crate (CLAUDE.md, "Crate layout") holds Cargo.toml, src/,
# build.rs, testdata/ and the files below that a crate names. tests/ holds only
# the tests of the crate's binary, which run it through CARGO_BIN_EXE_*: Cargo
# sets it for the tests of tests/ alone.
crate_files=" crates/oxia-share/oxia-proto/googleapis crates/oxia-share/oxia-proto/grpc-proto crates/oxia-test/oxia-compat/ledger.toml "
git ls-files crates | grep '/Cargo\.toml$' | while IFS= read -r manifest; do
  root=${manifest%/Cargo.toml}
  git ls-files "$root/" | while IFS= read -r f; do
    rel=${f#"$root"/}
    top=${rel%%/*}
    case $top in
      Cargo.toml | src | build.rs | testdata) continue ;;
    esac
    case $crate_files in
      *" $root/$top "*) continue ;;
    esac
    if [ "$top" = tests ] && [ "$rel" = "tests/${rel##*/}" ] && grep -q 'CARGO_BIN_EXE_' "$f"; then
      continue
    fi
    if [ "$top" = tests ]; then
      echo "$f: a test that doesn't run the crate's binary; move it to src/test/, under the module it tests"
    else
      echo "$f: the root of a crate holds Cargo.toml, src/, build.rs and testdata/ only"
    fi
  done
done | grep . && status=1

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
: >"$work/targets"
while IFS= read -r host; do
  crate_src=${host%%/src/*}/src
  rel=${host#"$crate_src"/}
  name=$(basename "$rel" .rs)
  reldir=$(dirname "$rel"); [ "$reldir" = . ] && reldir=
  case $name in
    mod) module=$reldir ;;
    lib | main) module=$name ;;
    *) module=${rel%.rs} ;;
  esac
  ups=$(printf '%s' "$reldir" | awk -F/ 'NF { for (i = 1; i <= NF; i++) printf "../" }')
  # The #[path] just above each `mod tests;`
  awk '
    /^[[:space:]]*(pub(\([^)]*\))?[[:space:]]+)?mod tests;/ {
      v = ""
      if (match(prev, /#\[path = "[^"]*"\]/)) { v = substr(prev, RSTART + 10, RLENGTH - 12) }
      print FNR, v
    }
    { prev = $0 }' "$host" | while read -r line value; do
    one=${ups}test/$module.rs
    split=${ups}test/$module/mod.rs
    if [ "$value" != "$one" ] && [ "$value" != "$split" ]; then
      echo "$host:$line: mod tests needs #[path = \"$one\"] (or \"$split\" for a split) on the line above"
      echo bad >>"$work/bad"
      continue
    fi
    target=$crate_src/test/${value#"$ups"test/}
    if ! git ls-files --error-unmatch "$target" >/dev/null 2>&1; then
      echo "$host:$line: $target, which its #[path] names, isn't in the repository"
      echo bad >>"$work/bad"
    fi
    echo "$target" >>"$work/targets"
  done
done < <(git ls-files 'crates/*/src/*.rs' | grep -v '/src/test/' |
  xargs grep -lE '^[[:space:]]*(pub(\([^)]*\))?[[:space:]]+)?mod tests;' || true)
[ ! -s "$work/bad" ] || status=1

# The files of the splits: declared by a mirror test/<m>/mod.rs
: >"$work/declared"
{ grep '/mod\.rs$' "$work/targets" || true; } | while IFS= read -r m; do
  dir=$(dirname "$m")
  sed -nE 's/^[[:space:]]*(pub(\([^)]*\))?[[:space:]]+)?mod ([a-z0-9_]+);.*/\3/p' "$m" |
    while IFS= read -r sub; do
      if [ -f "$dir/$sub.rs" ]; then echo "$dir/$sub.rs"; else echo "$dir/$sub/mod.rs"; fi
    done
done >"$work/declared"
sort -u "$work/targets" >"$work/t"
sort -u "$work/declared" >"$work/d"
comm -12 "$work/t" "$work/d" | while IFS= read -r f; do
  echo "$f: both the tests of a module and a file of the split beside it; rename the file of the split"
done | grep . && status=1
git ls-files 'crates/*/src/test/*.rs' | sort | comm -23 - <(sort -u "$work/t" "$work/d") |
  while IFS= read -r f; do
    echo "$f: under src/test/ but no #[path] or mod.rs declares it, so its tests never run"
  done | grep . && status=1
exit "$status"
