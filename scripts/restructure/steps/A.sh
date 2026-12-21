# Step A (sourced by restructure.sh): inside oxia-dataserver, the keys of the
# indexes and of the sessions move from the leader to the database, which
# reads and deletes them, so that the database no longer uses the leader and
# can become a crate of its own (E). Moves, re-exports and path rewrites; two
# db tests write the index entry that the leader's callback writes themselves.

D=crates/oxia-dataserver/src
L=$D/controller/lead
origin=$(mktemp)

# 1. The files of the keys
mv_module $L/secondary_indexes keys $D/db index_keys
mv_module $L/session_manager keys $D/db session_keys

# 2. The deletes of those keys, which the database's split filter calls
{ echo; extract $L/secondary_indexes/write.rs '^pub[(]crate[)] fn delete_entries'; } >> $D/db/index_keys.rs
{ echo; extract $L/session_manager/write.rs '^pub[(]crate[)] fn delete_shadow_key'; } >> $D/db/session_keys.rs
sed -i 's/^use oxia_proto::io::oxia::proto::v1::SecondaryIndexView;$/use oxia_proto::io::oxia::proto::v1::SecondaryIndexView;\nuse roble::Fs;/; s/^use crate::db::DbError;$/use crate::db::DbError;\nuse crate::db::kvstore::WriteBatch;/' $D/db/index_keys.rs
sed -i 's/^use oxia_proto::replication::Feature;$/use oxia_proto::proto::StorageEntryView;\nuse oxia_proto::replication::Feature;\nuse roble::Fs;/; s/^use crate::db::push_hex16;$/use crate::db::kvstore::WriteBatch;\nuse crate::db::{self, push_hex16};/' $D/db/session_keys.rs
# The keys are the database's API now: the leader reads and writes them.
sed -i -E 's/\bpub\((crate|super)\) /pub /g' $D/db/index_keys.rs $D/db/session_keys.rs

# 3. Declarations
sed -i 's/^mod db;$/mod db;\npub mod index_keys;/; s/^mod sequences;$/mod sequences;\npub mod session_keys;/' $D/db/mod.rs
sed -i '/^mod keys;$/d; /^pub(crate) use self::keys::{index_key, parse_secondary_index_key};$/d; /^pub(crate) use self::write::delete_entries;$/d' $L/secondary_indexes/mod.rs
sed -i '/^mod keys;$/d; /^pub(crate) use self::write::delete_shadow_key;$/d' $L/session_manager/mod.rs
sed -i '/^pub(crate) use self::secondary_indexes::{delete_entries, index_key, parse_secondary_index_key};$/d' $L/mod.rs
# The leader's modules reached the keys as their sibling
grep -rl 'super::keys::' $L/secondary_indexes | xargs -r sed -i 's/super::keys::/crate::db::index_keys::/g'
grep -rl 'super::keys::' $L/session_manager | xargs -r sed -i 's/super::keys::/crate::db::session_keys::/g'

# 4. The tests' builders of those keys go with them, into the database's
#    fixtures; the leader's tests keep their names through a re-export.
f=$D/db/db/tests/fixtures.rs
for item in '^pub[(]super[)] fn session_of' '^pub[(]super[)] fn shadow_of' '^pub[(]super[)] fn index_key_of'; do
  { echo; extract $L/tests.rs "$item" | sed 's/^pub(super) /pub(crate) /'; } >> $f
done
for c in EPHEMERAL_KEYS_BELOW_SLASH EPHEMERAL_KEYS_ABOVE_SLASH; do
  { echo; extract $L/session_manager/tests/fixtures.rs "^pub[(]in crate::controller::lead::session_manager[)] const $c" |
    sed 's/^pub(in crate::controller::lead::session_manager) /pub(crate) /'; } >> $f
done
grep -q '^use oxia_common::url::path_escape;$' $f || sed -i '0,/^use super::\*;$/s//use oxia_common::url::path_escape;\n\nuse super::*;/' $f
sed -i 's/^pub(crate) use self::fixtures::\*;$/pub(crate) use self::fixtures::*;\npub(crate) use crate::db::tests::{EPHEMERAL_KEYS_ABOVE_SLASH, EPHEMERAL_KEYS_BELOW_SLASH};/' $L/session_manager/tests/mod.rs

# 5. Two tests of the database wrote a record with an index through the
#    leader's callback, for its entry: they write the entry themselves, as the
#    callback does (an empty value at the index key).
r=$D/db/split_deferred_filter/tests/reads.rs
perl -0pi -e 's/            &mut crate::controller::lead::WrapperUpdateCallback::default\(\),\n        \)\n        \.await;\n(        let filter)/            &mut crate::db::NoOpCallback,\n        )\n        .await;\n        put_raw(&db, &index_entry_key("idx", b"x", "a"), &[]).await;\n$1/' $r
perl -0pi -e 's/            &mut crate::controller::lead::WrapperUpdateCallback::default\(\),\n        \)\n        \.await;\n(        db\.close)/            &mut crate::db::NoOpCallback,\n        )\n        .await;\n        put_raw(&db, &index_entry_key("idx", b"x", "k-150a"), &[]).await;\n$1/' $r

# 6. Paths
git ls-files $D/db/index_keys.rs $D/db/index_keys $D/db/session_keys.rs $D/db/session_keys | sed 's|$| oxia_dataserver|' > "$origin"
rewrite "$HERE/maps/A.map" "$origin"
[ -f "$HERE/fixes/A.sh" ] && bash "$HERE/fixes/A.sh"
rm -f "$origin"
finish
commit "refactor(rust): move the keys of the indexes and sessions from the leader to the database" \
"The database reads and deletes these keys (split filters, prefix iterator), so
it used the leader. With the keys in the database, it no longer does, and can
become a crate of its own. Moves and path rewrites; two database tests write
the index entry that the leader's callback writes themselves."
