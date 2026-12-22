#!/usr/bin/env bash
# Fixes after E's moves: what the data server uses of the database.
set -euo pipefail
. "$(dirname "$0")/../lib.sh"
l=crates/oxia-db/src/lib.rs
# The leader decodes the records and answers a get with the database's helpers
sed -i 's/^pub(crate) use self::db::{decode_entry, decode_record, push_hex16, set_not_found};$/pub use self::db::{decode_entry, decode_record, push_hex16, set_not_found};/' $l
sed -i -E 's/^pub\(crate\) fn (set_not_found|push_hex16|decode_entry|decode_record)/pub fn \1/' crates/oxia-db/src/db/records.rs
sed -i "s/^pub(crate) use self::records::{decode_entry, decode_record, push_hex16, set_not_found};$/pub use self::records::{decode_entry, decode_record, push_hex16, set_not_found};/" crates/oxia-db/src/db/mod.rs
# and its tests set the split filters with the database's fixtures
sed -i 's/^pub(crate) mod split_deferred_filter;$/pub mod split_deferred_filter;/' $l
# The justfile skips the sim-only tests by name: in oxia-db and oxia-wal, db::
# and wal:: are the crates. wal's trimmer tests are named test_trimm*, which
# keeps the filter off oxia-db's notifications trimmer.
sed -i -E 's/(["[:space:]])db::notifications::trimmer::tests::/\1notifications::trimmer::tests::/g; s/(["[:space:]])wal::readonly_segments::/\1readonly_segments::/g; s/(["[:space:]])wal::factory::/\1factory::/g; s/(["[:space:]])wal::trimmer::tests::(["[:space:]])/\1trimmer::tests::test_trimm\2/g' justfile
