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

# Checks that no code detaches a task, which nothing would then wait for: the
# `oxia_async::Tasks` of its owner starts it (the rust-code skill). The tests may.
#
# No build needed: plain bash and grep, so it runs on Linux and macOS.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

# The files that detach a task, once each
readonly ALLOWED=(
  # `Tasks` itself
  crates/oxia-share/oxia-async/src/tasks.rs
  # The tasks of a store of roble, which waits for them as it closes
  crates/oxia-dataserver/oxia-ds-db/src/kvstore/open.rs
)

found=$(git grep --untracked -nE '(\.|::)detach\b' -- 'crates/*.rs' ':!crates/**/src/test/**' ':!crates/**/tests/**') || [ $? -eq 1 ]
for file in "${ALLOWED[@]}"; do
  if [ "$(grep -c "^$file:" <<< "$found")" != 1 ]; then
    echo "$file doesn't detach a task exactly once: update ALLOWED, or the file" >&2
    exit 1
  fi
  found=$(grep -v "^$file:" <<< "$found" || true)
done
if [ -n "$found" ]; then
  echo "$found"
  echo "nothing waits for the tasks above: start them with the oxia_async::Tasks of their owner" >&2
  exit 1
fi
