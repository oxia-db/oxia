# Step F (sourced by restructure.sh): the ledger of the Go tests moves into a
# new crate, oxia-compat, with a test that its paths name tests; the docs
# describe the crates; these scripts go into the repository.

# 1. oxia-compat
mkdir -p crates/oxia-compat
cp -r "$HERE/files/oxia-compat/src" "$HERE/files/oxia-compat/tests" crates/oxia-compat/
git mv tests/compat/ledger.toml crates/oxia-compat/ledger.toml
git grep -lI 'tests/compat/ledger\.toml' -- ':!*.go' | xargs -r sed -i 's|tests/compat/ledger\.toml|crates/oxia-compat/ledger.toml|g'
sed -i 's/|tests\/compat\/|/|/' .github/workflows/rust.yaml
cat > crates/oxia-compat/Cargo.toml <<EOF
$(sed -n '/^#/p;/^$/q' Cargo.toml)
[package]
name = "oxia-compat"
description = "The compatibility of the Rust servers with Go's: the ledger of the Go tests"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
license.workspace = true
repository.workspace = true
publish = false

[lints]
workspace = true
EOF
add_member oxia-compat leaf
sort_workspace

# 2. Docs
bash "$HERE/fixes/F-docs.sh"
bash "$HERE/fixes/F-ledger.sh"
finish
# 3. The scripts of the restructure, and the migration of other branches
if [ "$HERE" != "$(pwd)/scripts/restructure" ]; then
  mkdir -p scripts/restructure
  rsync -a --exclude rsrewrite/rsrewrite --exclude "*-bin" "$HERE/" scripts/restructure/
  cp "$HERE/rust-migrate-branch.sh" scripts/rust-migrate-branch.sh
  rm -f scripts/restructure/rust-migrate-branch.sh
  printf "rsrewrite/rsrewrite\n*-bin\n" > scripts/restructure/.gitignore
fi
finish
commit "refactor(rust): add oxia-compat with the ledger of the Go tests, the docs of the crates, and the restructure scripts" \
"The ledger of the Go tests moves into a new crate, oxia-compat, whose test
checks that each ported path names a test. The docs describe the crates
(docs/rust, CLAUDE.md). scripts/restructure redoes this change from its base,
and scripts/rust-migrate-branch.sh moves another branch onto the new crates."
