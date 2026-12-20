# Copyright 2023-2026 The Oxia Authors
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

# The tasks of the repository. Run `just` to list them. Override a variable on
# the command line, before the recipe: `just GOOS=linux GOARCH=arm64 ...`.

set shell := ["bash", "-o", "pipefail", "-c"]

# The platforms that `distribution` builds for
PLATFORMS := "linux/amd64 windows/amd64 darwin/amd64"

# The arguments of `release-build`, which CI passes on the command line; the
# environment variables of the same names are the defaults
OUTPUT_DIR := env("OUTPUT_DIR", "")
OUTPUT_NAME := env("OUTPUT_NAME", "")
GOOS := env("GOOS", "")
GOARCH := env("GOARCH", "")

PROTOC_GO_INJECT_TAG := env("PROTOC_GO_INJECT_TAG", "protoc-go-inject-tag")

# The files that .github/codecov.yml ignores
COVERAGE_EXCLUDE := '\.pb\.go:|^github\.com/oxia-db/oxia/(oxiad/coordinator/rpc/rpctest/|tests/mock/|cmd/client/common/client_mock\.go:|common/rpc/mock\.go:|cmd/main\.go:|oxiad/maelstrom/main\.go:|cmd/wal/perf/cmd\.go:)'

# The version that `oxia version` prints: the latest tag, without its "v"
version_cmd := "git describe --tags --always --match 'v*' | sed 's/^v//'"

# List the recipes
default:
    @just --justfile {{ justfile() }} --list --unsorted

# Build bin/oxia
build:
    go build -tags disable_trap -ldflags "-X main.version=$({{ version_cmd }})" -v -o bin/oxia ./cmd

# Cross-compile bin/oxia_<os>_<arch> for each of PLATFORMS
distribution:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "Starting Go multi-platform executable build..."
    for platform in {{ PLATFORMS }}; do
        GOOS=${platform%/*}
        GOARCH=${platform#*/}
        OUTPUT_NAME=bin/oxia_${GOOS}_${GOARCH}
        if [ "$GOOS" = "windows" ]; then OUTPUT_NAME=${OUTPUT_NAME}.exe; fi
        echo "Building $GOOS/${GOARCH} to ${OUTPUT_NAME}"
        GOOS=${GOOS} GOARCH=${GOARCH} go build \
            -ldflags "-X main.version=$({{ version_cmd }})" \
            -tags disable_trap \
            -v \
            -o ${OUTPUT_NAME} ./cmd
    done
    echo "All platforms built successfully! Executables are located in the bin/ directory."

# Build a release: just OUTPUT_DIR=dist/oxia OUTPUT_NAME=oxia GOOS=linux GOARCH=amd64 release-build
release-build: (_require "OUTPUT_DIR" OUTPUT_DIR) (_require "OUTPUT_NAME" OUTPUT_NAME) (_require "GOOS" GOOS) (_require "GOARCH" GOARCH)
    @mkdir -p {{ OUTPUT_DIR }}/bin {{ OUTPUT_DIR }}/conf
    GOOS={{ GOOS }} GOARCH={{ GOARCH }} go build \
        -tags disable_trap \
        -ldflags "-X main.version=$({{ version_cmd }})" \
        -v \
        -o {{ OUTPUT_DIR }}/bin/{{ OUTPUT_NAME }} ./cmd
    @cp conf/dataserver.yaml {{ OUTPUT_DIR }}/conf/
    @cp conf/coordinator.yaml {{ OUTPUT_DIR }}/conf/

# Fails when a variable that a recipe needs is empty
[private]
_require name value:
    @test -n "{{ value }}" || (echo "ERROR: {{ name }} is required" && exit 1)

# Build bin/oxia-maelstrom, the node of the Maelstrom tests
maelstrom:
    go build -tags disable_trap -v -o bin/oxia-maelstrom ./oxiad/maelstrom

# -coverpkg counts the code that any test exercises, so the integration tests
# under tests/ add to the coverage of the packages they run. coverignore then
# removes the blocks marked with // coverage-ignore from the profile.

# Run the Go tests with race detection, writing coverage.out
test: build
    go test -race -coverpkg=github.com/oxia-db/oxia/... -coverprofile=coverage.out \
        ./cmd/...     \
        ./common/...  \
        ./dev/...     \
        ./oxiad/...   \
        ./tests/...
    go run ./dev/coverignore -trim github.com/oxia-db/oxia/ coverage.out

# A block appears once per test binary that runs it, so it is covered when any
# of its counts is not zero.

# Fail on any block of coverage.out outside COVERAGE_EXCLUDE that no test runs
check-coverage:
    @grep -vE '{{ COVERAGE_EXCLUDE }}' coverage.out | awk 'NR > 1 { if ($NF > 0) hit[$1] = 1; \
    else if (!($1 in hit)) hit[$1] = 0 } \
    END { for (b in hit) if (!hit[b]) { print "not covered: " b; n++ } exit n > 0 }'

# Run the kvscript tests
test-kv:
    go test -race -timeout 5m ./tests/kvscript/...

# Needs golangci-lint (e.g. brew install golangci-lint)

# Run golangci-lint and go vet on every module of the Go workspace
lint:
    go work edit -json | jq -r '.Use[].DiskPath'  | xargs -I{} golangci-lint run {}/...
    go work edit -json | jq -r '.Use[].DiskPath'  | xargs -I{} go vet -tags disable_trap -stdmethods=false ./{}/...

# Remove the Go binaries and the generated deepcopy files
clean:
    rm -f bin/oxia bin/oxia-maelstrom
    rm -rf pkg/generated/*
    find . -type f -name '*.deepcopy.go' | xargs rm -f

# Build the Docker image oxia:latest
docker:
    docker build -t oxia:latest .

# Build the Docker image oxia:latest for linux/x86_64 and linux/arm64
docker_multi_arch:
    docker buildx build --platform linux/x86_64,linux/arm64 -t oxia:latest .

# Needs protoc-gen-go, protoc-gen-go-grpc and protoc-gen-go-vtproto in
# $GOPATH/bin (go install github.com/planetscale/vtprotobuf/cmd/protoc-gen-go-vtproto@latest),
# and protoc-go-inject-tag (go install github.com/favadi/protoc-go-inject-tag@v1.4.0)

# Regenerate the Go code of common/proto
proto:
    @command -v {{ PROTOC_GO_INJECT_TAG }} >/dev/null || (echo "protoc-go-inject-tag not found; run: go install github.com/favadi/protoc-go-inject-tag@v1.4.0" >&2; exit 1)
    cd common/proto && \
    protoc \
        --go_out=. \
        --go_opt paths=source_relative \
        --plugin protoc-gen-go="${GOPATH}/bin/protoc-gen-go" \
        --go-grpc_out=. \
        --go-grpc_opt paths=source_relative \
        --plugin protoc-gen-go-grpc="${GOPATH}/bin/protoc-gen-go-grpc" \
        --go-vtproto_out=. \
        --go-vtproto_opt paths=source_relative \
        --plugin protoc-gen-go-vtproto="${GOPATH}/bin/protoc-gen-go-vtproto" \
        --go-vtproto_opt=features=marshal+unmarshal+unmarshal_unsafe+size+pool+equal+clone \
        *.proto compat/*.proto && \
    {{ PROTOC_GO_INJECT_TAG }} -input=metadata.pb.go -remove_tag_comment

# Remove the generated *.pb.go files one directory down
proto_clean:
    rm -f */*.pb.go

# Needs clang-format (e.g. brew install clang-format)

# Format proto/*.proto
proto_format:
    clang-format -i --style=Google proto/*.proto

# Needs protoc-gen-protolint (go install github.com/yoheimuta/protolint/cmd/protoc-gen-protolint)

# Lint proto/*.proto
proto_lint:
    protoc --proto_path ./proto \
        --protolint_out . \
        --protolint_opt config_dir_path=. \
        --protolint_opt proto_root=./proto \
        proto/*.proto

# Needs protoc-gen-doc (go install github.com/pseudomuto/protoc-gen-doc/cmd/protoc-gen-doc)

# Generate docs/proto/proto.md from proto/*.proto
proto_doc:
    protoc --doc_out=docs/proto --doc_opt=markdown,proto.md proto/*.proto

# Format and lint proto/*.proto
proto_quality: proto_format proto_lint

# Download the TLA+ tools into tlaplus/.tools
fetch-tla-tools:
    mkdir -p tlaplus/.tools
    cd tlaplus/.tools && \
        curl -fsSLO https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar && \
        curl -fsSLO https://github.com/tlaplus/CommunityModules/releases/download/202211012231/CommunityModules-deps.jar

# The state space is too large to check exhaustively: simulate random traces
tla:
    cd tlaplus && \
        java -XX:+UseParallelGC -DTLA-Library=.tools/CommunityModules-deps.jar -jar .tools/tla2tools.jar \
            -deadlock -workers auto -simulate num=20000 -depth 80 \
            OxiaReplication.tla

# Check every state of a small model of the TLA+ spec, in about 30 minutes
tla-full:
    cd tlaplus && \
        java -XX:+UseParallelGC -DTLA-Library=.tools/CommunityModules-deps.jar -jar .tools/tla2tools.jar \
            -deadlock -workers auto -checkpoint 0 -config OxiaReplicationSmall.cfg \
            OxiaReplication.tla

# Verify the license headers of the Go files
license-check:
    @command -v go-license > /dev/null || go install github.com/palantir/go-license@latest
    find . -type f -name '*.go' | grep -v '.pb.go' | xargs go-license --config=.github/license.yml --verify

# Add the missing license headers to the Go files
license-format:
    @command -v go-license > /dev/null || go install github.com/palantir/go-license@latest
    find . -type f -name '*.go' | grep -v '.pb.go' | xargs go-license --config=.github/license.yml

# Write the JSON schemas of the configuration files to conf/schema
generate-conf-schema: build
    bin/oxia config create-schema -o conf/schema

# The Rust workspace (crates/). These run what CI (rust.yaml) runs.

# Format the Rust code
rust-fmt:
    cargo fmt --all

# Check the format of the Rust code
rust-fmt-check:
    cargo fmt --all --check

# lib.rs and mod.rs hold declarations only, and a module with submodules is
# foo/mod.rs (CLAUDE.md, "Module files"): no build needed. It tests the
# check first, on scratch repositories.

# Check that the Rust module files hold declarations only
rust-module-files:
    .github/scripts/rust/module-files-test.sh
    .github/scripts/rust/module-files.sh

alias module-files := rust-module-files

# A code file has at most 500 lines and a test file at most 800, the tests are
# in test files, and crates/*/src holds .rs files only (CLAUDE.md, "Files and
# tests"): no build needed. --update lowers the numbers of the files that
# predate the limits, in .github/scripts/rust/file-size-allowlist.txt.

# Check the size and the layout of the Rust files
rust-source-files *args:
    .github/scripts/rust/source-files.sh {{ args }}

# The workspace denies unsafe code and warns on missing docs: -D warnings
# keeps both from decaying one allow at a time.

# Run clippy on the Rust workspace, failing on any warning
rust-lint: rust-module-files rust-source-files
    cargo clippy --workspace --all-targets --locked -- -D warnings

# Build the docs of the Rust workspace, failing on any rustdoc warning, such
# as a broken intra-doc link
rust-doc:
    RUSTDOCFLAGS=-Dwarnings cargo doc --workspace --no-deps --locked

# Run the Rust tests
rust-test:
    cargo test --workspace --locked -- {{ sim_only_skips }}

# A module's unit tests are in its tests.rs, or in the files of its tests/
# directory, which are test code and aren't counted.

coverage_ignore := '(^|/)tests\.rs$|/crates/[^/]+/src/(.*/)?tests/'

# Run the Rust tests under cargo-llvm-cov, writing target/coverage.json, then
# the simulated tests (sim_tests) under `--cfg compio_sim`, writing
# target/sim/coverage.json: only they reach the failpoints, which a test
# forces in a simulation, and the simulated cluster. The summary counts a line
# that either runs.
rust-coverage:
    cargo llvm-cov --workspace --locked --ignore-filename-regex "{{ coverage_ignore }}" \
        --json --output-path target/coverage.json -- {{ sim_only_skips }}
    {{ sim_env }} OXIA_SIM_SEEDS=1 OXIA_SIM_CHECK_DETERMINISM=0 \
        cargo llvm-cov --workspace --locked --ignore-filename-regex "{{ coverage_ignore }}" \
        --json --output-path target/sim/coverage.json -- {{ sim_tests }}

# Fail when the lines that the two reports of rust-coverage cover are below
# fail_under %
rust-check-coverage fail_under="99":
    python3 .github/scripts/rust/coverage-summary.py target/coverage.json target/sim/coverage.json \
        --fail-under "{{ fail_under }}"

# Simulated runs (docs/rust/5-testing.md): compio-sim simulates compio itself,
# with a seeded scheduler, virtual time, and simulated machines, disks and
# networks. Under `--cfg compio_sim`, compio is the compio-dst crates, the same
# release with the hooks compio-sim needs, so the build has a target directory
# of its own. A test runs simulated when its body runs through
# `oxia_runtime::dst::test`. compio-dst starts no runtime outside a simulation,
# so a test that starts real compio fails in this build: it is ignored there,
# with its reason.
sim_flags := "--cfg compio_sim"
sim_env := 'RUSTFLAGS="' + sim_flags + '" RUSTDOCFLAGS="' + sim_flags + '" CARGO_TARGET_DIR=target/sim'
# What the simulated runs skip: the tests of the gRPC connection and listener
# on h2 that start real compio (.github/scripts/rust/sim-skip-h2.txt), which go
# with the h2 code. Every other test runs under the cfg; one that can't says why
# with `#[cfg_attr(compio_sim, ignore = "sim: ..")]` (`git grep 'ignore = "sim:'`).
sim_tests := `grep -v '^#' .github/scripts/rust/sim-skip-h2.txt | sed 's/^/--skip /' | tr '\n' ' '`

# The tests that need virtual time, which the normal build skips: those of
# Oxia's gRPC server and connection on h2 (the files that grpc-compio
# replaces), and of the router, the WAL and the checksums, that ran on Oxia's
# own simulator and assert exact times or wait out minutes. They run in
# sim_tests.
sim_only := "rpc::grpc_server::grpc_server::tests:: rpc::connection::tests::test_keepalive_ rpc::grpc_server::listener::tests::test_grpc_server_serve_on_ checksum_scheduler::tests::test_checksum_scheduler_run_ends_with_the_director router::health::tests::test_watch_busy_client_gets_latest_status router::no_shard::tests::handshake::test_internal_handshake_from_two_coordinators router::service::tests::public_router::test_public_router_call_cancels_the_stream_when_the_deadline_passes router::service::tests::router_call::test_router_call_finds_the_shards_that_come_and_go wal::readonly_segments::tests::test_read_only_segments_get_evicts_expired_segments wal::readonly_segments::tests::test_read_only_segments_get_reports_eviction_failure checksum_scheduler::tests::test_checksum_scheduler_record_checksums controller::follow::follower_controller::tests::apply::test_follower_crash_after_wal_trim controller::lead::leader_controller::tests::recovery::test_leader_controller_crash_after_wal_trim db::notifications::trimmer::tests::test_notifications_trimmer_ends_once_the_store_is_gone db::notifications::trimmer::tests::test_notifications_trimmer_stops_when_database_closes wal::factory::tests::test_factory_new_wal_trims_until_closed wal::trimmer::tests:: router::no_shard::tests::push_shard_assignments::test_push_shard_assignments_in_one_order router::no_shard::tests::handshake::test_internal_handshake_binds_every_core_before_it_answers db::notifications::trimmer::tests::test_notifications_trimmer_trims_every_tenth_of_the_retention"
sim_only_skips := replace_regex(sim_only, '(\S+)', '--skip $1')

# Check the Rust workspace under compio-sim
sim-check:
    {{ sim_env }} cargo clippy --workspace --all-targets --locked -- -D warnings

# Run the Rust tests under compio-sim, `seeds` seeds per test, by default as a
# pull request's CI does: 8, the first twice to check that it replays
# (OXIA_SIM_CHECK_DETERMINISM_SEEDS=8 checks 8, as main's, and
# OXIA_SIM_CHECK_DETERMINISM=0 none): those of sim_tests, or those that the
# arguments filter, e.g. `just sim-test 1000 jitter`
sim-test seeds="8" *args=sim_tests:
    {{ sim_env }} OXIA_SIM_SEEDS={{ seeds }} OXIA_SIM_CHECK_DETERMINISM=${OXIA_SIM_CHECK_DETERMINISM:-1} \
        OXIA_SIM_CHECK_DETERMINISM_SEEDS=${OXIA_SIM_CHECK_DETERMINISM_SEEDS:-1} \
        cargo test --workspace --locked -- {{ args }}

# Build the simulated tests into target/sim/sim-tests.tar.zst, which CI builds
# once and its shards run (`sim-nextest` with `--archive-file`); needs
# cargo-nextest
sim-archive:
    {{ sim_env }} cargo nextest archive --workspace --locked --archive-file target/sim/sim-tests.tar.zst

# Run the simulated tests on cargo-nextest, a process per test, as CI does:
# `seeds` seeds per test, the first `checked` of them twice to check that they
# replay. The other arguments go to nextest, e.g. a CI shard runs
# `just sim-nextest 8 1 --archive-file target/sim/sim-tests.tar.zst
# --workspace-remap . --partition count:1/4`. Needs cargo-nextest.
sim-nextest seeds="8" checked="1" *args="--workspace --locked":
    {{ sim_env }} OXIA_SIM_SEEDS={{ seeds }} OXIA_SIM_CHECK_DETERMINISM=1 \
        OXIA_SIM_CHECK_DETERMINISM_SEEDS={{ checked }} \
        cargo nextest run --profile sim {{ args }} -- {{ sim_tests }}

# Run `seeds` seeds per test from seed `first`, as the nightly run shards a deep
# run, e.g. `just sim-shard 4096 1024`
sim-shard first seeds *args=sim_tests:
    {{ sim_env }} OXIA_SIM_FIRST_SEED={{ first }} OXIA_SIM_SEEDS={{ seeds }} \
        OXIA_SIM_CHECK_DETERMINISM=${OXIA_SIM_CHECK_DETERMINISM:-1} \
        cargo test --workspace --locked -- {{ args }}

# Replay one seed of compio-sim, e.g. `just sim-replay 10 test_jitter`
sim-replay seed *args:
    {{ sim_env }} OXIA_SIM_SEED={{ seed }} cargo test --workspace --locked -- {{ args }}

# The tests' ledger, tests/compat/ledger.toml (docs/rust/5-testing.md §2): each
# Go test of a package that has a table, at the baseline commit of Cargo.toml,
# has an entry, and each Rust test that it names exists. A Rust test can be in
# one build only: on Linux alone, under compio-sim alone, or outside it alone.
# So it lists the tests of the normal and the simulated builds, and runs on
# Linux only, as the simulated build does. It reads the Go tests with git, at
# the baseline, which a shallow clone lacks.

# Check the tests' ledger against the Go tests and the Rust tests, on Linux
rust-ledger:
    @mkdir -p target/sim
    cargo test --workspace --locked --no-run --message-format=json-render-diagnostics > target/test-build.json
    {{ sim_env }} cargo test --workspace --locked --no-run --message-format=json-render-diagnostics \
        > target/sim/test-build.json
    python3 .github/scripts/rust/ledger.py target/test-build.json target/sim/test-build.json

# Build bin/oxia-maelstrom-rs, the Rust node of the Maelstrom tests
rust-maelstrom:
    cargo build --release --locked -p oxia-testing --bin oxia-maelstrom-rs
    mkdir -p bin
    cp target/release/oxia-maelstrom-rs bin/
