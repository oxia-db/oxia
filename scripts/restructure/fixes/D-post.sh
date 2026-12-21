#!/usr/bin/env bash
# Fixes after D's manifests: the test fixtures that cross the new crates.
set -euo pipefail
. "$(dirname "$0")/../lib.sh"
# TLS: certificates and temporary directories, for the tests of auth, http,
# metrics and rpc.
expose_tests oxia-tls crates/oxia-tls/src/lib.rs
publish_items crates/oxia-tls/src/tests/mod.rs crates/oxia-tls/src/tests/fixtures.rs
test_util_feature oxia-tls rcgen tracing-subscriber
for c in $(git grep -l 'oxia_tls::tests' -- 'crates/*.rs' | cut -d/ -f2 | sort -u); do
  want_test_util $c oxia-tls
done
