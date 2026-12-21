#!/usr/bin/env bash
# The ledger's test (oxia-compat) found an entry whose test is gone: #2189
# deleted the deframer, and its test, when grpc-compio took over the framing.
set -euo pipefail
. "$(dirname "$0")/../lib.sh"
replace_text crates/oxia-compat/ledger.toml \
  'TestVtprotoCodec_UnmarshalMultiBuffer = { ported = "oxia_rpc::grpc::message::tests::test_message_deframer_takes_messages_cut_anywhere" }' \
  'TestVtprotoCodec_UnmarshalMultiBuffer = { not_applicable = "grpc-compio frames the messages of the calls since #2189, which deleted the deframer and its test" }'
