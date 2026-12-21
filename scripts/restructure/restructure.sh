#!/usr/bin/env bash
# The Rust crate restructure: one commit per step, each a mechanical change.
#   A  the keys of the indexes and sessions, from the leader to the database
#   B  oxia-runtime -> oxia-rt, and the oxia-proto cleanup
#   C  oxia-testing::sim -> oxia-integration, the rest of oxia-testing -> oxia-maelstrom
#   D  oxia-common -> crates named after their function
#   E  oxia-dataserver -> oxia-wal + oxia-db + oxia-dataserver
#   F  oxia-compat (the ledger of the Go tests), the docs, and these scripts
#
# Needs git, perl, go (the path rewriter and the manifest generator under
# rsrewrite/ are built on the first run), cargo and python3.
#
# Run from the root of a clean worktree based on origin/main. Each step checks
# whether it is done, so the script can be run again after a rebase or a failed
# step; each finished step is one commit. Mechanical only: git mv, generated
# lib.rs/Cargo.toml files, and path rewrites (rsrewrite), zero behaviour change.
#
#   restructure.sh [A|B|C|D|E|F|all]
set -euo pipefail
test -f Cargo.toml && test -d crates || { echo "run from the repository root" >&2; exit 1; }
HERE=$(cd "$(dirname "$0")" && pwd)
RW=$HERE/rsrewrite/rsrewrite
CG=$HERE/rsrewrite/cargogen-bin
# The tools are Go modules of their own, outside the repository's go.work
for t in rsrewrite:. cargogen-bin:cargogen testutil-bin:testutil; do
  bin=${t%%:*} dir=${t#*:}
  [ -x "$HERE/rsrewrite/$bin" ] || (cd "$HERE/rsrewrite/$dir" && GOWORK=off go build -o "$HERE/rsrewrite/$bin" .)
done

commit() { git add -A && git commit -q -s -m "$1" -m "${2:-}" && echo "committed: $1"; }

# ---- helpers -------------------------------------------------------------

# mv_path SRC DST: git mv, creating DST's directory; no-op if SRC is gone.
mv_path() { [ -e "$1" ] || return 0; mkdir -p "$(dirname "$2")"; git mv "$1" "$2"; }

# mv_module SRCDIR NAME DSTDIR [NEWNAME]: moves NAME.rs and NAME/ (a module
# and its submodules or tests) from SRCDIR to DSTDIR.
mv_module() {
  local new=${4:-$2}
  mv_path "$1/$2.rs" "$3/$new.rs"
  mv_path "$1/$2" "$3/$new"
}

# mv_dir_as_crate SRCDIR CRATE: SRCDIR/mod.rs becomes the crate's lib.rs and
# everything beside it goes to the crate's src/.
mv_dir_as_crate() {
  local src=$1 dst=crates/$2/src f
  mkdir -p "$dst"
  for f in "$src"/*; do
    [ "$(basename "$f")" = mod.rs ] && continue
    git mv "$f" "$dst/"
  done
  git mv "$src/mod.rs" "$dst/lib.rs"
  rmdir "$src" 2>/dev/null || true
}

LICENSE_RS=$(sed -n 1,13p crates/oxia-proto/src/lib.rs)

# write_lib CRATE DOC BODY: a lib.rs of declarations only.
write_lib() {
  printf '%s\n\n%s\n\n%s\n' "$LICENSE_RS" "$2" "$3" > "crates/$1/src/lib.rs"
}

# pub_items FILE: the names of the public items of a file, for its re-export.
pub_items() {
  grep -oE '^pub (async )?(unsafe )?(const fn|fn|struct|enum|const|static|type|trait) [A-Za-z_][A-Za-z0-9_]*' "$1" |
    awk '{print $NF}' | sort | paste -sd, - | sed 's/,/, /g'
}

. "$HERE/lib.sh"

# rewrite MAP [ORIGIN]: rewrites the Rust paths of every tracked text file that
# can name a crate path (code, ledger, allowlists, docs).
rewrite() {
  local files
  files=$(git ls-files -- 'crates/*.rs' 'tests/compat/*' 'crates/*/ledger.toml' \
    '.github/scripts/rust/*.txt' '.github/workflows/*.yaml' 'docs/rust/*.md' CLAUDE.md AGENTS.md justfile)
  # shellcheck disable=SC2086
  $RW -map "$1" ${2:+-origin "$2"} $files > /dev/null
}

# record_origin CRATE ORIGIN_CRATE OUT: notes that the files now in CRATE were
# written for ORIGIN_CRATE, so that their `crate::` paths resolve against it.
record_origin() {
  git ls-files "crates/$1/src" | grep '\.rs$' | sed "s|\$| $2|" >> "$3"
}

# crate_manifest CRATE FROM DESCRIPTION
crate_manifest() {
  $CG -from "$2" -dir "crates/$1" -name "$1" -description "$3" -header Cargo.toml
}

# add_member CRATE: workspace member and workspace dependency.
add_member() {
  grep -q "\"crates/$1\"" Cargo.toml || sed -i "s|^members = \[|members = [\n    \"crates/$1\",|" Cargo.toml
  [ "${2:-}" = leaf ] && return 0 # nothing depends on it: no workspace dependency
  grep -q "^$1 = { path" Cargo.toml ||
    sed -i "0,/^oxia-[a-z-]* = { path/s||$1 = { path = \"crates/$1\" }\n&|" Cargo.toml
}
remove_member() {
  sed -i "\|\"crates/$1\",|d; /^$1 = { path/d" Cargo.toml
}

# sort_workspace: keeps members and the oxia-* path dependencies sorted.
sort_workspace() {
  awk '
    /^members = \[/ { print; inm = 1; n = 0; next }
    inm && /^\]/ { asort(m); for (i = 1; i <= n; i++) print m[i]; inm = 0; print; next }
    inm { m[++n] = $0; next }
    /^oxia-[a-z-]* = \{ path/ { p[++np] = $0; held = 1; next }
    held && !/^oxia-[a-z-]* = \{ path/ { asort(p); for (i = 1; i <= np; i++) print p[i]; held = 0 }
    { print }' Cargo.toml > Cargo.toml.new && mv Cargo.toml.new Cargo.toml
}

# fix_deps CRATE: replaces oxia-common (and other gone crates) in an existing
# crate's manifest by the workspace crates its sources name.
fix_deps() {
  local m=crates/$1/Cargo.toml c
  for c in $(grep -rh '' "crates/$1/src" "crates/$1/build.rs" 2>/dev/null | grep -vE '^\s*//' | grep -oE '\boxia_[a-z_]+' | sort -u); do
    local pkg=${c//_/-}
    [ "$pkg" = "$1" ] && continue
    [ -d "crates/$pkg" ] || continue
    if ! grep -qE "^$pkg(\.workspace| =)" "$m"; then
      # code or test only?
      if git grep -qE "\\b$c(::|;|[[:space:]]+as[[:space:]])" -- "crates/$1/src" ':!*/tests.rs' ':!*/tests/*'; then
        sed -i "0,/^\[dependencies\]/s||[dependencies]\n$pkg.workspace = true|" "$m"
      else
        sed -i "0,/^\[dev-dependencies\]/s||[dev-dependencies]\n$pkg.workspace = true|" "$m"
      fi
    fi
  done
  for c in "$@"; do :; done
}
drop_dep() { sed -i "/^$2\(\.workspace\| =\)/d" "crates/$1/Cargo.toml"; }

copy_allocator() { # CRATE: the test-only global allocator of the data-path tests
  cp crates/oxia-proto/src/allocator.rs "crates/$1/src/allocator.rs"
  git add "crates/$1/src/allocator.rs"
}
ALLOCATOR_DECL='#[cfg(all(test, not(target_env = "msvc")))]
mod allocator;'

# allowlist_paths: the CI allowlists name files by path: those that moved in
# this step follow, and each list stays sorted (LC_ALL=C).
allowlist_paths() {
  local f o n
  git add -A
  git diff --cached -M --name-status HEAD | awk '$1 ~ /^R/ {print $2" "$3}' |
    while read -r o n; do
      o=$(printf "%s" "$o" | sed 's/[.]/\\./g')
      sed -i -E "s#^$o(::| |\$)#$n\\1#" .github/scripts/rust/*allowlist.txt
    done
  for f in .github/scripts/rust/*allowlist.txt; do
    { awk '!data && (/^#/ || /^$/) {print; next} {data=1}' "$f"
      awk '!data && (/^#/ || /^$/) {next} {data=1; print}' "$f" | LC_ALL=C sort; } > "$f.new" && mv "$f.new" "$f"
  done
}

finish() { cargo update --workspace --quiet; cargo fmt --all; allowlist_paths; }

# ---- A: the keys, from the leader to the database --------------------------
step_A() {
  if [ -f crates/oxia-dataserver/src/db/index_keys.rs ] || [ -f crates/oxia-db/src/index_keys.rs ]; then echo "A: done"; return; fi
  . "$HERE/steps/A.sh"
}

# ---- B -----------------------------------------------------------------------
step_B() {
  if [ -d crates/oxia-rt ] && ! git grep -qE 'oxia[-_]runtime' -- crates Cargo.toml; then
    echo "B: done"; return; fi
  bash "$HERE/steps/external/rename-rt.sh"
  bash "$HERE/steps/external/proto-cleanup.sh"
  commit "refactor(rust)!: rename oxia-runtime to oxia-rt, and clean up oxia-proto" \
"oxia-runtime keeps every module, as oxia-rt. oxia-proto: key_sorting.rs is
metadata_ext.rs, as in Go, and the legacy client service, whose generated module
is empty, leaves build.rs (the file and the service stay)."
}

# ---- C -----------------------------------------------------------------------
step_C() {
  if [ -d crates/oxia-maelstrom ]; then echo "C: done"; return; fi
  [ -d crates/oxia-integration ] || bash "$HERE/steps/external/move.sh"
  . "$HERE/steps/C.sh"
}

# ---- D: oxia-common ------------------------------------------------------------
D_MAP=$HERE/maps/D.map
step_D() {
  if [ ! -d crates/oxia-common ]; then echo "D: done"; return; fi
  local C=crates/oxia-common/src origin
  origin=$(mktemp)

  # 1. constant: each constant goes to the crate of its function.
  local cst=$C/constant/constant.rs
  mkdir -p crates/oxia-key/src crates/oxia-config/src
  { printf '%s\n\n//! The prefix of the keys that Oxia keeps for itself.\n\n' "$LICENSE_RS"
    extract "$cst" '^pub const INTERNAL_KEY_PREFIX'; } > crates/oxia-key/src/internal_key.rs
  { printf '%s\n\n//! The defaults of the options that the servers share.\n\n' "$LICENSE_RS"
    extract "$cst" '^pub const DEFAULT_NAMESPACE'; echo
    extract "$cst" '^pub const DEFAULT_PUBLIC_PORT'; echo
    extract "$cst" '^pub const DEFAULT_INTERNAL_PORT'; } > crates/oxia-config/src/defaults.rs
  local sm=crates/oxia-dataserver/src/controller/lead/session_manager
  { printf '%s\n\n//! The bounds of the timeout of a session.\n\nuse std::time::Duration;\n\n' "$LICENSE_RS"
    extract "$cst" '^pub const MAX_SESSION_TIMEOUT'; echo
    extract "$cst" '^pub const MIN_SESSION_TIMEOUT'; } > $sm/timeouts.rs
  sed -i 's/^mod sessions;$/mod sessions;\nmod timeouts;/' $sm/mod.rs
  sed -i 's/^pub(super) use self::sessions::Sessions;$/pub(super) use self::sessions::Sessions;\npub use self::timeouts::{MAX_SESSION_TIMEOUT, MIN_SESSION_TIMEOUT};/' $sm/mod.rs
  { printf '%s\n\n//! The metadata keys of the calls and the size of their frames.\n\n' "$LICENSE_RS"
    local k
    for k in MAX_GRPC_FRAME_SIZE METADATA_TERM METADATA_NAMESPACE METADATA_SHARD_ID \
      METADATA_SPLIT_HASH_RANGE_MIN METADATA_SPLIT_HASH_RANGE_MAX \
      METADATA_SPLIT_PARENT_HASH_RANGE_MIN METADATA_SPLIT_PARENT_HASH_RANGE_MAX METADATA_INSTANCE_ID; do
      extract "$cst" "^pub const $k:"; echo
    done; } > $C/rpc/grpc/metadata_keys.rs
  git add crates/oxia-key/src/internal_key.rs crates/oxia-config/src/defaults.rs $sm/timeouts.rs $C/rpc/grpc/metadata_keys.rs
  git rm -q -f $cst
  sed -i 's/^mod headers;$/mod headers;\nmod metadata_keys;/' $C/rpc/grpc/mod.rs
  sed -i "s/^pub use self::message::/pub use self::metadata_keys::{\n    MAX_GRPC_FRAME_SIZE, METADATA_INSTANCE_ID, METADATA_NAMESPACE, METADATA_SHARD_ID,\n    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN, METADATA_SPLIT_PARENT_HASH_RANGE_MAX,\n    METADATA_SPLIT_PARENT_HASH_RANGE_MIN, METADATA_TERM,\n};\npub use self::message::/" $C/rpc/grpc/mod.rs

  # 2. The listener's bind, its error, and the check of a temporary accept
  #    error: the gRPC server and the /metrics server both listen with them.
  local L=$C/rpc/grpc_server/listener
  mkdir -p crates/oxia-http/src
  git mv $L/bind.rs crates/oxia-http/src/listener.rs
  { echo; extract $L/server.rs '^pub struct StartError'; echo; extract $L/server.rs '^impl StartError'
    echo; extract $L/accept.rs '^pub[(]crate[)] fn is_temporary'; } >> crates/oxia-http/src/listener.rs
  sed -i '/^use super::server::StartError;$/d' crates/oxia-http/src/listener.rs
  sed -i 's/^pub(crate) fn is_temporary/pub fn is_temporary/; s/^    pub(super) fn new(name/    pub fn new(name/' crates/oxia-http/src/listener.rs
  sed -i '/^pub use self::bind::bind;$/d; /^mod bind;$/d; /^pub(crate) use self::accept::is_temporary;$/d' $L/mod.rs
  sed -i '/^pub(crate) use listener::is_temporary;$/d; s/^pub use listener::{GrpcServer, StartError, bind};$/pub use listener::GrpcServer;/' $C/rpc/grpc_server/mod.rs
  sed -i 's/^pub use self::server::{GrpcServer, StartError};$/pub use self::server::GrpcServer;/' $L/mod.rs

  # 3. The crates. Order matters only for the moves.
  mv_module $C codec crates/oxia-yaml/src
  write_lib oxia-yaml "//! Reading the configuration files of the servers: YAML, as Go's yaml.v3
//! decoder reads it into the options (\`common/codec\`)." "mod codec;

pub use self::codec::{$(pub_items crates/oxia-yaml/src/codec.rs)};"

  mv_module $C crc crates/oxia-checksum/src
  copy_allocator oxia-checksum
  write_lib oxia-checksum "//! The checksum of the log's records and of the database's batches." "mod crc;

pub use self::crc::{$(pub_items crates/oxia-checksum/src/crc.rs)};

$ALLOCATOR_DECL"

  mv_dir_as_crate $C/time oxia-backoff

  mkdir -p crates/oxia-error/src
  mv_module $C/rpc/grpc status crates/oxia-error/src
  mv_module $C/constant errors crates/oxia-error/src
  git rm -q -f $C/constant/mod.rs
  sed -i '/^mod status;$/d; /^pub use self::status::{Code, Status, code_of};$/d' $C/rpc/grpc/mod.rs
  write_lib oxia-error "//! The statuses that the calls end with, as grpc-go gives them, and the errors
//! of Oxia's protocol, which map to them." "mod errors;
mod status;

pub use self::errors::{LeaderHint, ProtocolError, with_unknown_reason};
pub use self::status::{Code, Status, code_of};"

  local m
  for m in compare hash url validation; do mv_module $C $m crates/oxia-key/src; done
  copy_allocator oxia-key
  write_lib oxia-key "//! Oxia's keys: their encodings and order, their hash, the escaping of a key
//! inside another, and the checks of names and values." "pub mod compare;
pub mod hash;
mod internal_key;
pub mod url;
pub mod validation;

pub use self::internal_key::INTERNAL_KEY_PREFIX;

$ALLOCATOR_DECL"

  mv_dir_as_crate $C/security oxia-tls
  mv_dir_as_crate $C/option oxia-config
  sed -i '0,/^mod /s//mod defaults;\nmod /' crates/oxia-config/src/lib.rs
  sed -i '0,/^pub use /s//pub use self::defaults::{DEFAULT_INTERNAL_PORT, DEFAULT_NAMESPACE, DEFAULT_PUBLIC_PORT};\npub use /' crates/oxia-config/src/lib.rs

  mv_module $C logging crates/oxia-logging/src
  write_lib oxia-logging "//! The logger of the servers, set up from their log options." "mod logging;

pub use self::logging::{$(pub_items crates/oxia-logging/src/logging.rs)};"

  mv_module $C/rpc tcp crates/oxia-http/src
  mv_path $C/rpc/http1 crates/oxia-http/src/http1
  write_lib oxia-http "//! Listening on TCP, the TCP and TLS streams, and HTTP/1.1 on them, for the
//! servers' endpoints that aren't gRPC, such as /metrics, and the clients of
//! OIDC." "pub mod http1;
mod listener;
pub mod tcp;

pub use self::listener::{StartError, bind, is_temporary};"

  mv_dir_as_crate $C/metric oxia-metrics
  copy_allocator oxia-metrics
  printf '\n%s\n' "$ALLOCATOR_DECL" >> crates/oxia-metrics/src/lib.rs

  mv_dir_as_crate $C/rpc/auth oxia-auth

  # what remains of rpc is the gRPC client and server
  sed -i -E '/^pub(\([a-z]+\))? mod (auth|http1|tcp);$/d' $C/rpc/mod.rs
  mv_dir_as_crate $C/rpc oxia-rpc

  mv_module $C quorum crates/oxia-dataserver/src
  mv_module $C sharding crates/oxia-dataserver/src
  mv_module $C feature crates/oxia-dataserver/src
  sed -i 's/^pub mod assignment;$/pub mod assignment;\npub mod feature;/; s/^mod internal_rpc_server;$/mod internal_rpc_server;\npub mod quorum;\npub mod sharding;/' \
    crates/oxia-dataserver/src/lib.rs

  # testdata goes with its module, at the same relative path
  mv_path crates/oxia-common/testdata/rpc/auth crates/oxia-auth/testdata/rpc/auth
  mv_path crates/oxia-common/testdata/metric crates/oxia-metrics/testdata/metric

  # 4. Paths
  for m in oxia-yaml oxia-checksum oxia-backoff oxia-error oxia-key oxia-tls oxia-config \
    oxia-logging oxia-http oxia-metrics oxia-auth oxia-rpc; do
    record_origin $m oxia_common "$origin"
  done
  for f in quorum sharding feature; do
    git ls-files "crates/oxia-dataserver/src/$f.rs" "crates/oxia-dataserver/src/$f" | sed 's|$| oxia_common|' >> "$origin"
  done
  rewrite "$D_MAP" "$origin"
  [ -f "$HERE/fixes/D.sh" ] && bash "$HERE/fixes/D.sh"

  # 5. Manifests
  local from=crates/oxia-common/Cargo.toml
  crate_manifest oxia-yaml $from "Reading the configuration files of the Oxia servers, as Go's common/codec"
  crate_manifest oxia-checksum $from "The checksum of Oxia's log records and database batches"
  crate_manifest oxia-backoff $from "The backoff of the retries and the jitter of the periodic tasks, as Go's common/time"
  crate_manifest oxia-error $from "The gRPC statuses and the protocol errors of Oxia"
  crate_manifest oxia-key $from "Oxia's keys: encodings, order, hash, escaping and checks"
  crate_manifest oxia-tls $from "The TLS of the Oxia servers and clients"
  crate_manifest oxia-config $from "The options of the Oxia servers"
  crate_manifest oxia-logging $from "The logger of the Oxia servers"
  crate_manifest oxia-http $from "Listening on TCP, and HTTP/1.1 over TCP or TLS, for Oxia"
  crate_manifest oxia-metrics $from "The metrics of the Oxia servers, and their /metrics endpoint"
  crate_manifest oxia-auth $from "The authentication of Oxia's gRPC calls"
  crate_manifest oxia-rpc $from "gRPC for the Oxia clients and servers, on grpc-compio"
  git rm -q -r -f crates/oxia-common
  rm -rf crates/oxia-common
  remove_member oxia-common
  for m in oxia-yaml oxia-checksum oxia-backoff oxia-error oxia-key oxia-tls oxia-config \
    oxia-logging oxia-http oxia-metrics oxia-auth oxia-rpc; do add_member $m; done
  sort_workspace
  for m in $(ls crates); do
    [ -f crates/$m/Cargo.toml ] || continue
    if grep -q '^oxia-common' crates/$m/Cargo.toml; then drop_dep $m oxia-common; fi
    fix_deps $m
  done
  [ -f "$HERE/fixes/D-post.sh" ] && bash "$HERE/fixes/D-post.sh"
  finish
  rm -f "$origin"
  commit "refactor(rust)!: split oxia-common into crates named after their function" \
"oxia-common goes away: each of its modules moves to a crate of one purpose
(docs/rust/implementation-plan.md §2). Moves and path rewrites only."
}

# ---- E: oxia-dataserver --------------------------------------------------------
E_MAP=$HERE/maps/E.map
step_E() {
  if [ -d crates/oxia-db ]; then echo "E: done"; return; fi
  [ -f "$HERE/steps/E.sh" ] && . "$HERE/steps/E.sh"
}

# ---- F: oxia-maelstrom -----------------------------------------------------------
step_F() {
  if [ -d crates/oxia-compat ]; then echo "F: done"; return; fi
  . "$HERE/steps/F.sh"
}

case "${1:-all}" in
  A) step_A ;; B) step_B ;; C) step_C ;; D) step_D ;; E) step_E ;; F) step_F ;;
  all) step_A; step_B; step_C; step_D; step_E; step_F ;;
  *) echo "usage: $0 [A|B|C|D|E|F|all]" >&2; exit 2 ;;
esac
