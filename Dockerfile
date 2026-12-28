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

# The registry of the base images. CI pulls them from mirror.gcr.io, which
# serves Docker Hub's official images without its rate limits. Each image is
# pinned by the digest of its multi-platform index, the same on both
# registries, so the image is the same from either. To update one, take the
# digest from `docker buildx imagetools inspect <image>:<tag>`.
ARG REGISTRY=docker.io

# oxia-rs (D14), the Rust binary, beside oxia. Built for glibc and linked
# statically, so that it runs on alpine: musl's memcpy and memcmp, which a store
# calls for each key it compares or copies, made it up to 45% slower under load.
# Since glibc 2.34 the lookups of names in files and DNS are part of libc, so a
# static binary resolves names without glibc's NSS libraries.
FROM ${REGISTRY}/library/rust:1.100-slim@sha256:ad7ede69a91f2774ba938f9beeb7971568f056854f269b7be7b27cfb4d72062e AS oxia-rs

# git, for the version that `oxia-rs version` prints (crates/oxia-cli/build.rs),
# and make, which builds jemalloc, the allocator of oxia-rs
RUN apt-get update && apt-get install -y --no-install-recommends git make gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src/oxia

COPY . .

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/oxia/target \
    target="$(uname -m)-unknown-linux-gnu" \
    && RUSTFLAGS="-C target-feature=+crt-static" \
       cargo build --profile image --locked --target "$target" --bin oxia-rs \
    && cp "target/$target/image/oxia-rs" /oxia-rs

FROM ${REGISTRY}/library/golang:1.27-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build

RUN apk add --no-cache just git build-base bash

WORKDIR /src/oxia

# Copy the rest of the source
COPY . .

# Build using cache mounts for build cache and module cache
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    just build

FROM ${REGISTRY}/library/alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f AS runtime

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
