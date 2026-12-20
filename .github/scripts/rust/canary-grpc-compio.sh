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

# The grpc-compio canary: builds and tests the Rust workspace against
# grpc-compio's git branch (main by default) instead of its crates.io release,
# so a grpc-compio change that breaks Oxia shows up before it is released.
#
#   .github/scripts/rust/canary-grpc-compio.sh [branch] [recipe ...]
#
# The recipes default to rust-lint, rust-test and sim-test (the pull request
# tier). Each runs even if one before it failed; the script fails if any did.
#
# Every grpc-compio crate of [workspace.dependencies] is pointed at the branch.
# A `[patch.crates-io]` can't do it: it only applies while the branch's version
# still meets Oxia's requirement, and main is usually a minor version ahead
# (0.8 -> 0.9). So the requirement itself is rewritten, in the working tree
# only: Cargo.toml and Cargo.lock are restored on exit, and nothing is
# committed. compio-dst and compio-dst-io take grpc-compio's exact pins, as the
# workspace's rule is (Cargo.toml, compio-sim): the compio-dst that grpc-compio
# pins. Cargo resolves the rest, e.g. a newer compio-sim within its range.
#
# With GITHUB_STEP_SUMMARY set (GitHub Actions), the grpc-compio commit and the
# result of each step go to the job summary.
set -euo pipefail

repo=${GRPC_COMPIO_GIT:-https://github.com/mattisonchao/grpc-compio}
branch=${1:-main}
[ $# -eq 0 ] || shift
recipes=("$@")
[ ${#recipes[@]} -gt 0 ] || recipes=(rust-lint rust-test sim-test)

cd "$(git rev-parse --show-toplevel)"
summary=${GITHUB_STEP_SUMMARY:-/dev/null}

# Leave the committed manifest and lock file as they were.
backup=$(mktemp -d)
cp Cargo.toml Cargo.lock "$backup/"
upstream="$backup/grpc-compio"
restore() {
    cp "$backup/Cargo.toml" "$backup/Cargo.lock" .
    rm -rf "$backup"
}
trap restore EXIT

# grpc-compio's manifest, for its pins.
git clone --quiet --depth 1 --branch "$branch" "$repo" "$upstream"
tested=$(git -C "$upstream" rev-parse HEAD)
pin() {
    sed -n "s/^$1 = { *version = \"\(=[^\"]*\)\".*/\1/p" "$upstream/Cargo.toml"
}

crates=$(sed -n 's/^\(grpc-compio[a-z-]*\) = .*/\1/p' Cargo.toml)
[ -n "$crates" ] || { echo "no grpc-compio dependency in Cargo.toml" >&2; exit 1; }
for crate in $crates; do
    sed -i "s#^$crate = { *version = \"[^\"]*\"#$crate = { git = \"$repo\", branch = \"$branch\"#" Cargo.toml
done
for dep in compio-dst compio-dst-io; do
    want=$(pin "$dep")
    [ -n "$want" ] || continue
    sed -i "s#^$dep = { *version = \"[^\"]*\"#$dep = { version = \"$want\"#; s#^$dep = \"[^\"]*\"#$dep = \"$want\"#" Cargo.toml
done
git --no-pager diff -- Cargo.toml

# The recipes run with --locked: resolve once here.
cargo update -p grpc-compio
locked=$(sed -n "s|^source = \"git+$repo?branch=$branch#\([0-9a-f]*\)\"|\1|p" Cargo.lock | sort -u)
[ -n "$locked" ] || { echo "grpc-compio doesn't resolve to $repo ($branch)" >&2; exit 1; }
if [ "$locked" != "$tested" ]; then
    echo "::warning::$branch moved during the run: pins read at ${tested::12}, built at ${locked::12}"
fi
echo "grpc-compio $branch at $locked"

{
    echo "## grpc-compio canary"
    echo
    echo "grpc-compio \`$branch\` at [\`${locked::12}\`]($repo/commit/$locked), Oxia at \`$(git rev-parse --short=12 HEAD)\`"
    echo
    echo "| Step | Result | Time |"
    echo "|---|---|---|"
} >> "$summary"

failed=()
for recipe in "${recipes[@]}"; do
    echo "::group::just $recipe"
    start=$SECONDS
    if just "$recipe"; then status=passed; else status=FAILED; failed+=("$recipe"); fi
    echo "::endgroup::"
    echo "just $recipe: $status in $((SECONDS - start))s"
    echo "| \`just $recipe\` | $status | $((SECONDS - start))s |" >> "$summary"
done

if [ ${#failed[@]} -gt 0 ]; then
    echo "::error::grpc-compio ${locked::12} breaks: ${failed[*]}"
    # shellcheck disable=SC2016 # Markdown code, not a command substitution
    printf '\n**Failed:** %s. Reproduce with `just rust-canary-grpc-compio %s %s`.\n' \
        "${failed[*]}" "$branch" "${failed[*]}" >> "$summary"
    exit 1
fi
echo "grpc-compio ${locked::12} passes: ${recipes[*]}"
