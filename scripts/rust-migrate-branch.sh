#!/usr/bin/env bash
# Moves a branch onto the restructured crates (scripts/restructure): run it on
# the branch once it is rebased onto a main that has the restructure, from the
# root of the repository, then commit what it changes. It can be run again.
#
# 1. Files that the branch adds under an old path (crates/oxia-common/src/...,
#    crates/oxia-runtime/..., crates/oxia-dataserver/src/{wal,db}/...,
#    crates/oxia-testing/...) move to their new crate, as the restructure moved
#    their neighbours (git mv).
# 2. The paths in the code, the ledger, the CI allowlists, the workflows and the
#    docs follow: oxia_common::.. to the function crates, oxia_runtime to
#    oxia_rt, oxia_dataserver::{wal,db} to oxia_wal/oxia_db, oxia_testing to
#    oxia_maelstrom (scripts/restructure/maps/*.map, by the path rewriter).
# 3. Each crate's manifest gets the oxia-* crates its sources name.
# 4. The unit tests move to the src/test/ tree of their crate
#    (scripts/test-layout/move.sh): the tests that the branch adds or keeps
#    beside their code, in tests.rs or tests/, and their entries in the sim
#    allowlist. Its edits to tests that main already moved follow them when
#    git rebases the branch (rename detection).
# 5. cargo fmt and cargo check; whatever is still named after an old crate is
#    listed, for a hand fix.
set -euo pipefail
test -f Cargo.toml && test -d crates/oxia-rt || { echo "run from the root of a restructured checkout" >&2; exit 1; }
HERE=$(cd "$(dirname "$0")" && pwd)/restructure
# The rewriter is a Go module of its own, outside the repository's go.work
[ -x "$HERE/rsrewrite/rsrewrite" ] || (cd "$HERE/rsrewrite" && GOWORK=off go build -o rsrewrite .)
. "$HERE/lib.sh"

# 1. New files under old paths: the longest prefix wins.
MOVES='
crates/oxia-common/src/codec crates/oxia-yaml/src/codec
crates/oxia-common/src/crc crates/oxia-checksum/src/crc
crates/oxia-common/src/time crates/oxia-backoff/src
crates/oxia-common/src/constant/errors crates/oxia-error/src/errors
crates/oxia-common/src/rpc/grpc/status crates/oxia-error/src/status
crates/oxia-common/src/compare crates/oxia-key/src/compare
crates/oxia-common/src/hash crates/oxia-key/src/hash
crates/oxia-common/src/url crates/oxia-key/src/url
crates/oxia-common/src/validation crates/oxia-key/src/validation
crates/oxia-common/src/security crates/oxia-tls/src
crates/oxia-common/src/option crates/oxia-config/src
crates/oxia-common/src/logging crates/oxia-logging/src/logging
crates/oxia-common/src/rpc/tcp crates/oxia-http/src/tcp
crates/oxia-common/src/rpc/http1 crates/oxia-http/src/http1
crates/oxia-common/src/metric crates/oxia-metrics/src
crates/oxia-common/src/rpc/auth crates/oxia-auth/src
crates/oxia-common/src/rpc crates/oxia-rpc/src
crates/oxia-common/src/quorum crates/oxia-dataserver/src/quorum
crates/oxia-common/src/sharding crates/oxia-dataserver/src/sharding
crates/oxia-common/src/feature crates/oxia-db/src/feature
crates/oxia-common/testdata/rpc/auth crates/oxia-auth/testdata/rpc/auth
crates/oxia-common/testdata/metric crates/oxia-metrics/testdata/metric
crates/oxia-runtime crates/oxia-rt
crates/oxia-proto/src/key_sorting crates/oxia-proto/src/metadata_ext
crates/oxia-dataserver/src/controller/lead/secondary_indexes/keys crates/oxia-db/src/index_keys
crates/oxia-dataserver/src/controller/lead/session_manager/keys crates/oxia-db/src/session_keys
crates/oxia-dataserver/src/wal crates/oxia-wal/src
crates/oxia-dataserver/src/db crates/oxia-db/src
crates/oxia-dataserver/src/feature crates/oxia-db/src/feature
crates/oxia-testing/src/sim crates/oxia-integration/src
crates/oxia-testing crates/oxia-maelstrom
tests/compat/ledger.toml crates/oxia-compat/ledger.toml
'
origin=$(mktemp)
target_of() { # FILE: its new path, or nothing
  local f=$1 best="" new="" o n
  while read -r o n; do
    [ -n "$o" ] || continue
    case "$f" in "$o"|"$o".rs|"$o"/*|"$o".rs/*) ;; *) continue ;; esac
    if [ ${#o} -gt ${#best} ]; then best=$o new=$n; fi
  done <<< "$MOVES"
  [ -n "$best" ] || return 0
  local rest=${f#"$best"}
  echo "$new$rest"
}
for f in $(git ls-files crates tests/compat); do
  t=$(target_of "$f")
  [ -n "$t" ] && [ "$t" != "$f" ] || continue
  old_crate=$(echo "$f" | cut -d/ -f2 | tr - _)
  mkdir -p "$(dirname "$t")"
  git mv "$f" "$t"
  echo "moved $f -> $t"
  echo "$t $old_crate" >> "$origin"
done

# 2. Paths, step by step, as the restructure rewrote them
files=$(git ls-files -- 'crates/*.rs' 'crates/*/ledger.toml' '.github/scripts/rust/*.txt' \
  '.github/workflows/*.yaml' 'docs/rust/*.md' AGENTS.md '.agents/skills/*.md' justfile)
# shellcheck disable=SC2086
sed -i -E 's/\boxia-runtime\b/oxia-rt/g; s/\boxia_runtime\b/oxia_rt/g; s/\boxia-testing\b/oxia-maelstrom/g' $files
for m in A C D E; do
  # shellcheck disable=SC2086
  "$HERE/rsrewrite/rsrewrite" -map "$HERE/maps/$m.map" -origin "$origin" $files > /dev/null
done
rm -f "$origin"

# 3. Manifests
for c in $(ls crates); do
  [ -f "crates/$c/Cargo.toml" ] || continue
  sed -i '/^oxia-common\(\.workspace\| =\)/d; s/^oxia-runtime\(\.workspace\| =\)/oxia-rt\1/; s/^oxia-testing\(\.workspace\| =\)/oxia-maelstrom\1/' "crates/$c/Cargo.toml"
  for d in $(grep -rh '' "crates/$c/src" 2>/dev/null | grep -vE '^\s*//' | grep -oE '\boxia_[a-z_]+' | sort -u); do
    pkg=${d//_/-}
    [ "$pkg" != "$c" ] && [ -d "crates/$pkg" ] || continue
    grep -qE "^$pkg(\.workspace| =)" "crates/$c/Cargo.toml" ||
      sed -i "0,/^\[dependencies\]/s||[dependencies]\n$pkg.workspace = true|" "crates/$c/Cargo.toml"
  done
done

# 4. Tests to src/test/
scripts/test-layout/move.sh

# 5. Check
cargo fmt --all
cargo check --workspace --all-targets || true
left=$(git grep -nE 'oxia[-_](common|runtime|testing)\b' -- crates .github docs AGENTS.md .agents justfile Cargo.toml || true)
if [ -n "$left" ]; then
  echo "still named after an old crate (fix by hand):"
  echo "$left"
fi
