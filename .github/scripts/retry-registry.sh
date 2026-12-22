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

# Runs a command, e.g. `docker build`, and runs it again with backoff when it
# fails on a transient error of an image registry: a 5xx, a rate limit (429) or
# a network timeout while resolving, pulling or pushing an image. Any other
# failure, e.g. an error of the build itself, fails at once with the command's
# exit status.
#
# Usage: retry-registry.sh <command> [args...]
# RETRY_ATTEMPTS (default 4) caps the attempts; RETRY_DELAY (default 15) is the
# first wait in seconds, doubled after each attempt.

set -uo pipefail

attempts=${RETRY_ATTEMPTS:-4}
delay=${RETRY_DELAY:-15}

# A line about a registry operation that failed in a way that may pass.
registry='source metadata|manifests/|blobs/|registry|failed to (fetch|copy|do request|authorize)|toomanyrequests'
transient='50[0234] |\b(Bad Gateway|Service Unavailable|Gateway Time-?out|Internal Server Error)\b|429|toomanyrequests|TLS handshake timeout|i/o timeout|connection reset by peer|unexpected EOF|context deadline exceeded'

log=$(mktemp)
trap 'rm -f "$log"' EXIT

for ((attempt = 1; ; attempt++)); do
  "$@" 2>&1 | tee "$log"
  status=${PIPESTATUS[0]}
  if [ "$status" -eq 0 ]; then
    exit 0
  fi
  if ! grep -E "$registry" "$log" | grep -qE "$transient"; then
    exit "$status"
  fi
  if [ "$attempt" -ge "$attempts" ]; then
    echo "::error::Still a transient registry error after $attempt attempts"
    exit "$status"
  fi
  echo "::warning::Transient registry error (attempt $attempt of $attempts): retrying in ${delay}s"
  sleep "$delay"
  delay=$((delay * 2))
done
