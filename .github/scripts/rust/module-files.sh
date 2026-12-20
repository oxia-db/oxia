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
  done < <(git ls-files 'crates/*/src/*lib.rs' 'crates/*/src/*mod.rs' | grep -E '/(lib|mod)\.rs$' | sort)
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

# A module with submodules is foo/mod.rs, not foo.rs beside foo/: a foo/
# that holds only foo's tests, foo/tests.rs or the files under foo/tests/, is
# the exception (foo/tests/mod.rs is a module file, checked above).
if [ "$#" -eq 0 ]; then
  while IFS= read -r f; do
    dir="${f%.rs}"
    if git ls-files "$dir/" | awk -v d="$dir/" '
      /\.rs$/ && $0 != d "tests.rs" && index($0, d "tests/") != 1 { found = 1 }
      END { exit !found }'; then
      echo "$f: a module with submodules; move it to $dir/mod.rs"
      status=1
    fi
  done < <(git ls-files 'crates/*/src/*.rs' | grep -vE '/(lib|main|mod|tests)\.rs$')
fi
exit "$status"
