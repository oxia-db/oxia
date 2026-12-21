def edit(p, old, new, required=True):
    s = open(p).read()
    if old not in s:
        if required and not p.startswith('docs/'): raise SystemExit(f"{p}: not found: {old[:60]!r}")
        if p.startswith('docs/'): print(f"move_edits: {p}: text not found, left as is: {old[:60]!r}")
        return
    open(p, 'w').write(s.replace(old, new))
p = 'crates/oxia-integration/src/lib.rs'; s = open(p).read()
a = s.index('//! The simulation'); b = s.index('mod client;')
# Each module of the simulated cluster is built under --cfg compio_sim only,
# rather than the whole crate, so that code of the crate that needs no
# simulation (the checkers of histories) builds and tests in the plain build
body = ''.join(('#[cfg(compio_sim)]\n' + line if line.startswith(('mod ', 'pub use ')) else line)
               for line in s[b:].splitlines(keepends=True))
s = s[:a] + '''//! The end-to-end tests of Oxia on compio-sim (docs/rust/5-testing.md §5).
//!
//! The simulated cluster is built with `RUSTFLAGS="--cfg compio_sim"` only. It
//! runs each data server as a process of compio-sim on a machine of its own,
//! with its files on a simulated disk of its own and the sockets of a server
//! of its own, which compio-sim simulates; the servers and their clients reach
//! each other over compio-sim's network, which a test can partition, clog and
//! slow down (`compio_sim::net`).

''' + body
open(p, 'w').write(s)
edit('crates/oxia-testing/src/lib.rs', '''//! What tests the Rust data server from outside it, as the Go code has it
//! beside the server: the node that Maelstrom runs, as `oxiad/maelstrom`, and
//! the simulation of a cluster on compio-sim, under `--cfg compio_sim`
//! (docs/rust/5-testing.md).''', '''//! The node that Maelstrom runs against the Rust data server, as
//! `oxiad/maelstrom` is in Go (docs/rust/5-testing.md). The simulation of a
//! cluster is in `oxia-integration`.''')
edit('crates/oxia-testing/src/lib.rs', 'pub mod maelstrom;\n#[cfg(compio_sim)]\npub mod sim;\n', 'pub mod maelstrom;\n')
p = 'crates/oxia-testing/Cargo.toml'
edit(p, 'description = "The simulated cluster and the Maelstrom node of the Rust data server (not shipped)"', 'description = "The Maelstrom node of the Rust data server (not shipped)"')
edit(p, 'roble = { workspace = true, features = ["sim"] }', 'roble.workspace = true')
edit(p, '''# The simulated cluster (`sim`), built under `--cfg compio_sim` only: compio-sim's
# machines, processes and network.
[target.'cfg(compio_sim)'.dependencies]
compio-sim.workspace = true

''', '')
p = 'docs/rust/implementation-plan.md'
edit(p, "| `oxia-testing` | The simulated cluster and its checkers ([testing](5-testing.md) §5), and the node that Maelstrom runs, as `oxiad/maelstrom` is today. | No |",
     "| `oxia-testing` | The node that Maelstrom runs, as `oxiad/maelstrom` is today. | No |\n| `oxia-integration` | The end-to-end tests on compio-sim: the simulated cluster, its faults and its checkers ([testing](5-testing.md) §5). | No |")
edit(p, "Go and Rust data servers in one run. `oxia-testing` simulates a cluster of Rust data", "Go and Rust data servers in one run. `oxia-integration` simulates a cluster of Rust data")
edit(p, "- The simulation and the Maelstrom node, in `oxia-testing`.", "- The simulation, in `oxia-integration`, and the Maelstrom node, in `oxia-testing`.")
edit('docs/rust/5-testing.md', """simulated cluster is `oxia-testing`'s `sim` module. These go in that order: the
cluster moves to `oxia-integration`; the failpoints (§4) and the tests that need
virtual time become plain; CI simulates `oxia-integration` alone and counts the
coverage of the normal build alone (§6); then each crate's unit tests drop `dst`, and
`dst`, the allowlist and `sim_only` are deleted.""", """simulated cluster is already in `oxia-integration`. The rest goes in that order:
the failpoints (§4) and the tests that need virtual time become plain; CI simulates
`oxia-integration` alone and counts the coverage of the normal build alone (§6); then
each crate's unit tests drop `dst`, and `dst`, the allowlist and `sim_only` are
deleted.""", required=False)
# The text of docs/rust/5-testing.md before #2217 (#2215 adds the History line)
edit('docs/rust/5-testing.md', "- The simulated cluster of `oxia-testing` (`sim`, built under the cfg only) runs each",
     "- The simulated cluster of `oxia-integration` (built under the cfg only) runs each", required=False)
edit('docs/rust/5-testing.md', "(`sim::History`)", "(`oxia_integration::History`)", required=False)
