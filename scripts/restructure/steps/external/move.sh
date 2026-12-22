#!/usr/bin/env bash
# PR 1 of the test architecture: moves oxia-testing's sim module into
# crates/oxia-integration. Run once from the root of a clean worktree (it fails on
# a tree where the move is already done); re-run it on a fresh base to redo it.
set -euo pipefail
S=$(cd "$(dirname "$0")" && pwd)
mkdir -p crates/oxia-integration/src
for f in crates/oxia-testing/src/sim/*; do
  b=$(basename "$f"); [ "$b" = mod.rs ] && continue
  git mv "$f" crates/oxia-integration/src/
done
git mv crates/oxia-testing/src/sim/mod.rs crates/oxia-integration/src/lib.rs
rmdir crates/oxia-testing/src/sim 2>/dev/null || true
grep -rl 'crate::sim::' crates/oxia-integration/src | xargs -r sed -i 's/crate::sim::/crate::/g'
# The runtime crate is oxia-runtime, or oxia-rt once the restructure renamed it
if grep -q '^oxia-rt = ' Cargo.toml; then runtime=oxia-rt; else runtime=oxia-runtime; fi
sed "s/@RUNTIME@/$runtime/" $S/integration-Cargo.toml > crates/oxia-integration/Cargo.toml
sed -i 's|    "crates/oxia-dataserver",|    "crates/oxia-dataserver",\n    "crates/oxia-integration",|' Cargo.toml
if command -v python3 >/dev/null; then python3 -I $S/move_edits.py; else nix shell nixpkgs#python3 -c python3 -I $S/move_edits.py; fi
