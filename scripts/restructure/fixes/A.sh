#!/usr/bin/env bash
# Fixes after A's moves: the leader's writes call the deletes that moved.
set -euo pipefail
. "$(dirname "$0")/../lib.sh"
L=crates/oxia-dataserver/src/controller/lead
w=$L/secondary_indexes/write.rs
grep -q '^use crate::db::index_keys::delete_entries;$' $w || sed -i '0,/^use crate::db::kvstore::WriteBatch;$/s//use crate::db::index_keys::delete_entries;\nuse crate::db::kvstore::WriteBatch;/' $w
w=$L/session_manager/write.rs
grep -q '^use crate::db::session_keys::delete_shadow_key;$' $w || sed -i '0,/^use crate::db::kvstore::WriteBatch;$/s//use crate::db::kvstore::WriteBatch;\nuse crate::db::session_keys::delete_shadow_key;/' $w
# The tests of the session keys take their fixtures from the database's.
t=crates/oxia-dataserver/src/db/session_keys/tests.rs
sed -i '/^use crate::controller::lead::session_manager::tests::\*;$/d' $t
grep -q 'EPHEMERAL_KEYS_ABOVE_SLASH, EPHEMERAL_KEYS_BELOW_SLASH' $t || sed -i '0,/^use super::\*;$/s//use super::*;\nuse crate::db::tests::{EPHEMERAL_KEYS_ABOVE_SLASH, EPHEMERAL_KEYS_BELOW_SLASH};/' $t
sed -i '/^use oxia_common::url::path_escape;$/d' crates/oxia-dataserver/src/controller/lead/tests.rs
must_use crates/oxia-dataserver/src/db/index_keys.rs range_bound
must_use crates/oxia-dataserver/src/db/session_keys.rs as_session_key key_to_id shadow_keys_range
