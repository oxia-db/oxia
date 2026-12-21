#!/usr/bin/env bash
# PR B (1/2) of the Rust restructure round: renames the crate oxia-runtime to
# oxia-rt (package `oxia-rt`, lib `oxia_rt`). Every module stays in it, including
# `allocation` (`test-util`) and `dst`. Paths only, zero behaviour change.
#
# Run from the root of the worktree. Idempotent: a step that is already done is
# a no-op. It doesn't commit. Needs git, sed and, for the last step, cargo
# (rustfmt), on PATH.
set -euo pipefail
test -f Cargo.toml && test -d crates || { echo "run from the repository root" >&2; exit 1; }

# 1. The directory
if [ -d crates/oxia-runtime ]; then
  git mv crates/oxia-runtime crates/oxia-rt
fi

# 2. Every tracked text file that names the crate: Cargo.toml files, Cargo.lock
#    (the name keeps its place in the sorted lists: oxia-rs < oxia-rt <
#    oxia-runtime), the .rs files, the justfile, CLAUDE.md, docs/rust (D36/D42 notes
#    included), tests/compat/ledger.toml and the .github/scripts/rust allowlists.
#    Go code doesn't name it.
files=$(git grep -lIE 'oxia[-_]runtime' -- . ':!*.go' || true)
if [ -n "$files" ]; then
  # shellcheck disable=SC2086
  sed -i -E 's/\boxia-runtime\b/oxia-rt/g; s/\boxia_runtime\b/oxia_rt/g' $files
fi

# 3. Shorter paths: rustfmt may re-wrap or re-sort some `use` lines.
cargo fmt --all

left=$(git grep -nIE 'oxia[-_]runtime' -- . ':!*.go' || true)
if [ -n "$left" ]; then
  echo "still naming oxia-runtime:" >&2; echo "$left" >&2; exit 1
fi
echo "rename-rt: done"
