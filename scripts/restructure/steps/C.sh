# Step C (sourced by restructure.sh), after the move of the simulated cluster
# into oxia-integration (steps/external/move.sh): oxia-testing, which now only
# holds the Maelstrom node, becomes oxia-maelstrom.

git mv crates/oxia-testing crates/oxia-maelstrom
sed -i 's/^name = "oxia-testing"$/name = "oxia-maelstrom"/' crates/oxia-maelstrom/Cargo.toml
remove_member oxia-testing; add_member oxia-maelstrom leaf; add_member oxia-integration leaf
sed -i "/^oxia-integration = { path/d" Cargo.toml
sort_workspace
git grep -lI 'oxia-testing' -- ':!*.go' ':!Cargo.lock' | xargs -r sed -i 's/\boxia-testing\b/oxia-maelstrom/g'
rewrite "$HERE/maps/C.map"
finish
commit "test(rust)!: move the simulated cluster into oxia-integration, and rename oxia-testing to oxia-maelstrom" \
"The simulated cluster moves to a new crate, oxia-integration, for the
black-box scenarios under compio-sim (docs/rust/5-testing.md §5). What stays,
the Maelstrom node, is oxia-maelstrom, with the same binary."
