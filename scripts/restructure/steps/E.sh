# Step E (sourced by restructure.sh): oxia-dataserver's storage becomes two
# crates, oxia-wal and oxia-db (with the negotiated features, which the
# database applies). The test fixtures that the data server's tests share with
# the database's compile under oxia-db's `test-util` feature.

D=crates/oxia-dataserver/src
origin=$(mktemp)

# 1. Moves
mv_dir_as_crate $D/wal oxia-wal
mv_dir_as_crate $D/db oxia-db
mv_module $D feature crates/oxia-db/src
# The data server's shared test helpers (logs, processes, stores on disk) use
# the database's log capture, and the database's tests use them: they go with
# the database's fixtures.
mv_path $D/tests.rs crates/oxia-db/src/db/tests/harness.rs
sed -i '/^pub mod db;$/d; /^pub mod wal;$/d; /^pub mod feature;$/d' $D/lib.rs
perl -0pi -e 's/\n#\[cfg\(test\)\]\nmod tests;\n/\n/' $D/lib.rs
sed -i '0,/^mod checkpoint;$/s//mod checkpoint;\npub mod feature;/' crates/oxia-db/src/lib.rs
# the fixtures module of the database's tests re-exports the helpers
t=crates/oxia-db/src/db/tests/mod.rs
sed -i '0,/^mod golden;$/s//mod golden;\nmod harness;/' $t

# 2. The test modules of the database compile under `test-util` too, and the
#    fixtures that other crates' tests use are public there.
expose_crate_tests oxia-db
expose_crate_tests oxia-wal
publish_items crates/oxia-db/src/db/tests/harness.rs
sed -i '0,/^pub use self::fixtures::\*;$/s//pub use self::fixtures::*;\npub use self::harness::{CapturedLogs, OnDisk, dst_test, logged, output};/' $t

# 3. Allocators of the data-path tests
copy_allocator oxia-wal; copy_allocator oxia-db
for c in oxia-wal oxia-db; do
  grep -q '^mod allocator;$' crates/$c/src/lib.rs || printf '\n%s\n' "$ALLOCATOR_DECL" >> crates/$c/src/lib.rs
done

# 4. Paths
record_origin oxia-wal oxia_dataserver "$origin"
record_origin oxia-db oxia_dataserver "$origin"
rewrite "$HERE/maps/E.map" "$origin"
[ -f "$HERE/fixes/E.sh" ] && bash "$HERE/fixes/E.sh"

# 5. Manifests
from=crates/oxia-dataserver/Cargo.toml
crate_manifest oxia-wal $from "The write-ahead log of the Oxia data server"
crate_manifest oxia-db $from "The database of a shard of the Oxia data server: its records, notifications, sequences and splits"
$HERE/rsrewrite/testutil-bin crates/oxia-db/Cargo.toml
$HERE/rsrewrite/testutil-bin crates/oxia-wal/Cargo.toml
for m in oxia-wal oxia-db; do add_member $m; done
sort_workspace
for m in $(ls crates); do
  [ -f crates/$m/Cargo.toml ] || continue
  fix_deps $m
done
for c in oxia-dataserver oxia-wal; do want_test_util $c oxia-db; done
want_test_util oxia-dataserver oxia-wal
[ -f "$HERE/fixes/E-post.sh" ] && bash "$HERE/fixes/E-post.sh"
finish
rm -f "$origin"
commit "refactor(rust)!: split the write-ahead log and the database out of oxia-dataserver" \
"oxia-wal and oxia-db are crates of their own: a change to the server's code no
longer rebuilds them, and their tests build without the data server's.
oxia-db's test fixtures, which the data server's tests use, compile under its
test-util feature. Moves and path rewrites only."
