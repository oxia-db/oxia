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

# Checks that the data plane, the crates of crates/oxia-dataserver/oxia-dsdp/,
# oxia-key and oxia-checksum, sees no message of the coordinator
# (docs/rust/2-architecture.md §1): the control plane, oxia-dscp, decodes the
# calls of the OxiaCoordination service and passes the shard plain arguments.
# The messages share the protobuf package
# `replication` with those of the replication, which the data plane uses, so
# the check is on their names, in the code, the tests and the comments alike.
#
# No build needed: plain bash and grep, so it runs on Linux and macOS.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

# The crates of the data plane
readonly CRATES=(
  crates/oxia-dataserver/oxia-dsdp/oxia-db
  crates/oxia-dataserver/oxia-dsdp/oxia-dsdp
  crates/oxia-dataserver/oxia-dsdp/oxia-wal
  crates/oxia-dataserver/oxia-key
  crates/oxia-dataserver/oxia-checksum
  crates/oxia-dataserver/oxia-shard
  crates/oxia-dataserver/oxia-db
)

# The messages and the enums of the OxiaCoordination service, with their views
readonly MESSAGES=(
  OxiaCoordination
  CoordinationShardAssignmentsResponse
  HandshakeRequest HandshakeResponse HandshakeStatus
  GetInfoRequest GetInfoResponse
  NewTermRequest NewTermOptions NewTermResponse KeySortingType
  BecomeLeaderRequest BecomeLeaderResponse
  AddFollowerRequest AddFollowerResponse FollowerFeatures
  RemoveObserverRequest RemoveObserverResponse
  FreezeShardRequest FreezeShardResponse
  DeleteShardRequest DeleteShardResponse
  GetStatusRequest GetStatusResponse ServingStatus TermFeatures ShardStats
)

pattern="($(IFS='|'; echo "${MESSAGES[*]}"))(View)?"

files=()
for crate in "${CRATES[@]}"; do
  if [ ! -f "$crate/Cargo.toml" ]; then
    echo "no crate at $crate: update CRATES" >&2
    exit 2
  fi
  while IFS= read -r -d '' f; do
    if [ -f "$f" ]; then files+=("$f"); fi
  done < <(git ls-files --cached --others --exclude-standard -z -- "$crate")
done

rc=0
grep -nwE "$pattern" -- "${files[@]}" || rc=$?
case "$rc" in
  0)
    echo "oxia-dsdp uses the coordinator's messages above: oxia-dscp decodes them," \
      "and calls the shard with the data plane's own types" >&2
    exit 1
    ;;
  1) exit 0 ;;
  *) exit "$rc" ;;
esac
