# Shared helpers of the fix scripts.

# expose_tests CRATE MODPATH: a crate's test module, which other crates' tests
# use, compiles under `test-util` too (a feature that only dev-dependencies
# turn on), and its items become public. MODPATH is the file that declares it.
expose_tests() {
  local decl=$2
  perl -0pi -e 's/#\[cfg\(test\)\]\npub(\([a-z ]+\))? mod tests;/#[cfg(any(test, feature = "test-util"))]\n#[allow(missing_docs, missing_debug_implementations, dead_code, clippy::unwrap_used, clippy::must_use_candidate, clippy::wildcard_imports)]\npub mod tests;/' "$decl"
}

# publish_items FILE...: pub(crate)/pub(super)/pub(in ..) → pub, in test fixtures.
publish_items() {
  perl -pi -e 's/\bpub\((?:crate|super|in [a-z_:]+)\) (?!use )/pub /g; s/\bpub\((?:crate|super|in [a-z_:]+)\) use self::/pub use self::/g' "$@"
}

# test_util_feature CRATE DEP...: the crate gets a `test-util` feature that
# turns on the optional DEPs its test fixtures need.
test_util_feature() {
  local c=crates/$1/Cargo.toml; shift
  grep -q '^test-util = ' $c && return 0
  local feats="" d
  for d in "$@"; do
    feats="$feats\"dep:$d\", "
    grep -qE "^$d(\.workspace| =)" <(sed -n '/^\[dependencies\]/,/^\[/p' $c) ||
      sed -i "0,/^\[dependencies\]/s||[dependencies]\n$d = { workspace = true, optional = true }|" $c
  done
  feats=${feats%, }
  printf '\n[features]\n# The fixtures of the tests, for the tests of the crates that build on this one\ntest-util = [%s]\n' "$feats" >> $c
}

# want_test_util CRATE DEP: CRATE's tests use DEP's fixtures.
want_test_util() {
  local c=crates/$1/Cargo.toml
  grep -q "^$2 = { workspace = true, features = \[\"test-util\"\] }" $c && return 0
  sed -i "/^\[dev-dependencies\]/,/^\[/{/^$2\.workspace = true$/d}" $c
  if grep -q '^\[dev-dependencies\]' $c; then
    sed -i "0,/^\[dev-dependencies\]/s||[dev-dependencies]\n$2 = { workspace = true, features = [\"test-util\"] }|" $c
  else
    printf '\n[dev-dependencies]\n%s = { workspace = true, features = ["test-util"] }\n' "$2" >> $c
  fi
}
# extract FILE REGEX: removes from FILE the item whose first line matches
# REGEX, with the doc comments and attributes just above it, and prints it.
# The item ends at its first line that ends in ';' (a const) or, for a block, at
# the first line that is exactly '}'.
extract() {
  local file=$1 re=$2 tmp
  tmp=$(mktemp)
  awk -v re="$re" -v out="$tmp" '
    { line[NR] = $0 }
    END {
      s = 0
      for (i = 1; i <= NR; i++) if (line[i] ~ re) { s = i; break }
      if (!s) { print "extract: no match for " re > "/dev/stderr"; exit 1 }
      b = s
      while (b > 1 && line[b-1] != "") b--
      e = s
      if (line[s] ~ /(^|[ \t])(const|static)[ \t]/) { while (e <= NR && line[e] !~ /;[ \t]*$/) e++ }
      else if (line[s] !~ /;[ \t]*$/) { while (e <= NR && line[e] != "}") e++ }
      for (i = b; i <= e; i++) print line[i]
      # drop one blank line left behind
      if (e < NR && line[e+1] == "" && b > 1 && line[b-1] == "") e++
      for (i = 1; i <= NR; i++) if (i < b || i > e) print line[i] > out
    }' "$file"
  mv "$tmp" "$file"
}

# copy_item FILE REGEX: prints the item, as extract does, leaving FILE as is.
copy_item() {
  local tmp; tmp=$(mktemp); cp "$1" "$tmp"
  extract "$tmp" "$2"; rm -f "$tmp"
}

# must_use FILE NAME...: #[must_use] on the public functions NAME of FILE
# (clippy's must_use_candidate, for functions that became public).
must_use() {
  local f=$1 n; shift
  for n in "$@"; do
    perl -0pi -e "s/(?<!#\\[must_use\\])\\n(\\s*)pub fn $n(<|\\()/\\n\$1#[must_use]\\n\$1pub fn $n\$2/" "$f"
  done
}

# expose_crate_tests CRATE: every test module of CRATE compiles under its
# `test-util` feature too, with its items public, for the tests of the crates
# that build on it. Outside `cfg(test)` the test-only lints are allowed.
expose_crate_tests() {
  local f
  for f in $(git ls-files "crates/$1/src/*.rs" | grep -vE '/tests\.rs$|/tests/'); do
    perl -0pi -e 's/#\[cfg\(test\)\]\n(pub\([^)]*\) )?(mod tests;|use (self::[a-z_:]+::tests);)/#[cfg(any(test, feature = "test-util"))]\n#[allow(\n    missing_docs,\n    missing_debug_implementations,\n    clippy::unwrap_used,\n    clippy::expect_used,\n    clippy::must_use_candidate,\n    clippy::return_self_not_must_use,\n    clippy::new_without_default\n)]\n#[cfg_attr(not(test), allow(dead_code, unused_imports, clippy::all, clippy::pedantic))]\npub $2/g; s/#\[cfg\(any\(test, feature = "test-util"\)\)\]\n#\[allow\(\n(?:    [a-z_:]+,?\n)+\)\]\n#\[cfg_attr\(not\(test\), allow\([^\n]*\)\)\]\npub (use [^;]*;)/#[cfg(any(test, feature = "test-util"))]\npub $1/g' "$f"
  done
  publish_items $(git ls-files "crates/$1/src/*.rs" | grep -E '/tests\.rs$|/tests/')
}

# replace_text FILE OLD NEW: replaces the literal text OLD; a no-op once done.
replace_text() {
  OLD=$2 NEW=$3 perl -0pi -e 'BEGIN { $o = $ENV{OLD}; $n = $ENV{NEW} } s/\Q$o\E/$n/' "$1"
}
