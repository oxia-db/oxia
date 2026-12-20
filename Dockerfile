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

# oxia-rs (D14), the Rust binary, beside oxia. Built for musl, which links it
# statically, as alpine needs.
FROM rust:1.100-alpine AS oxia-rs

# git, for the version that `oxia-rs version` prints (crates/oxia-cli/build.rs),
# and make, which builds jemalloc, the allocator of oxia-rs
RUN apk add --no-cache musl-dev git make

WORKDIR /src/oxia

COPY . .

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/oxia/target \
    cargo build --release --locked --bin oxia-rs \
    && cp target/release/oxia-rs /oxia-rs

FROM golang:1.27-alpine AS build

RUN apk add --no-cache just git build-base bash

WORKDIR /src/oxia

# Copy the rest of the source
COPY . .

# Build using cache mounts for build cache and module cache
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    just build

FROM alpine:3.22 AS runtime

RUN apk add --no-cache bash bash-completion jq
RUN apk upgrade --no-cache

WORKDIR /oxia

COPY --from=build /src/oxia/bin/oxia /oxia/bin/oxia
COPY --from=oxia-rs /oxia-rs /oxia/bin/oxia-rs
COPY --from=build /src/oxia/conf/coordinator.yaml /oxia/conf/coordinator.yaml
COPY --from=build /src/oxia/conf/dataserver.yaml /oxia/conf/dataserver.yaml
ENV PATH=$PATH:/oxia/bin

RUN oxia completion bash > ~/.bashrc && oxia-rs completion bash >> ~/.bashrc

CMD [ "/bin/bash" ]
