#!/usr/bin/env bash
# PR B (2/2) of the Rust restructure round: the oxia-proto cleanup.
# - compat/client_grpc_sn.proto leaves build.rs's FILES and STRINGS_AS_BYTES: it
#   declares only a service, on client.proto's messages, so its generated module
#   is empty. The file (common/proto, shared with Go) and the service stay.
# - src/key_sorting.rs -> src/metadata_ext.rs, after Go's common/proto/metadata_ext.go.
# The vendored health.proto and google/rpc protos and allocator.rs are kept.
#
# Run from the root of the worktree, after rename-rt.sh or not. Idempotent. It
# doesn't commit. Needs git, sed and cargo (rustfmt) on PATH.
set -euo pipefail
P=crates/oxia-proto
test -f "$P/build.rs" || { echo "run from the repository root" >&2; exit 1; }

# 1. key_sorting.rs -> metadata_ext.rs. Its test stays in src/tests.rs, so the
#    ledger's path (oxia_proto::tests::test_key_sorting_type_to_key_sorting) holds.
if [ -f "$P/src/key_sorting.rs" ]; then
  git mv "$P/src/key_sorting.rs" "$P/src/metadata_ext.rs"
fi
sed -i 's/^mod key_sorting;$/mod metadata_ext;/' "$P/src/lib.rs"

# 2. build.rs: the SN compat file out of both lists, and the lists' sizes.
if grep -q '^    "compat/client_grpc_sn.proto",$' "$P/build.rs"; then
  sed -i '/^    "compat\/client_grpc_sn.proto",$/d' "$P/build.rs"
  sed -i 's/^const FILES: \[&str; 6\]/const FILES: [\&str; 5]/' "$P/build.rs"
  sed -i 's/^const STRINGS_AS_BYTES: \[&str; 4\]/const STRINGS_AS_BYTES: [\&str; 3]/' "$P/build.rs"
fi
sed -i 's#^/// The files of `common/proto`\.$#/// The files of `common/proto` that declare messages. `compat/client_grpc_sn.proto`\n/// declares only a service, on the messages of `client.proto`, which the router\n/// serves by its name.#' "$P/build.rs"

# 3. The shorter list fits on one line.
cargo fmt --all

grep -q '^mod metadata_ext;$' "$P/src/lib.rs"
test -f "$P/src/metadata_ext.rs"
if grep -q 'client_grpc_sn.proto",' "$P/build.rs"; then
  echo "build.rs still lists client_grpc_sn.proto" >&2; exit 1
fi
echo "proto-cleanup: done"
