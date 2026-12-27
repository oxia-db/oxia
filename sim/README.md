# The simulated builds' compio

The simulated builds (`--cfg compio_sim`, [docs/rust/5-testing.md](../docs/rust/5-testing.md))
run Oxia on compio-dst, compio with the hooks that compio-sim needs. Oxia's crates
take compio-dst under the cfg, but roble, from crates.io, depends on `compio`
itself: a second compio, which compio-sim doesn't simulate, so roble's `FileFs`
would not run in the simulation.

`config.toml` makes roble build on compio-dst in those builds only:

- it patches crates.io's `compio` with [`compio/`](compio), a crate of a few lines
  named `compio` 0.19.2 that re-exports compio-dst, at the version of the root
  `Cargo.toml`;
- the patch changes the resolve, so the simulated builds keep a lockfile of their
  own, [`Cargo.lock`](Cargo.lock): the repository's `Cargo.lock`, and every build
  without this config, stay on compio.

It also compiles the dependencies of those builds with `opt-level = 1`, as the
scenarios spend most of their time in them.

Every simulated recipe of the justfile passes `--config sim/config.toml`, and so
does CI: before the subcommands of cargo itself, but after the name of a plugin,
such as clippy or nextest, which wouldn't load it otherwise. `just sim-lock` regenerates the lockfile after a change of the
dependencies; CI checks that it is current.

Apart from that profile, this directory goes away once roble builds on compio-dst
under `--cfg compio_sim` itself.
