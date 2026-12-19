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

# The image of the chaos test's rust and mixed legs: the repository's image,
# whose `oxia server` starts the Rust data server, oxia-rs, in place of Go's:
# in every pod (DATA_SERVERS=rust), or in the pods of odd ordinal
# (DATA_SERVERS=mixed). The helm chart runs `oxia server`; the coordinator, the
# probes and perf stay Go.
ARG BASE=oxia:latest
FROM ${BASE}

ARG DATA_SERVERS=rust
ENV OXIA_DATA_SERVERS=${DATA_SERVERS}

# Before /oxia/bin in the PATH
COPY --chmod=0755 oxia /usr/local/bin/oxia
