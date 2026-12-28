# oxia-sim: a workaround for roble's file system

roble's `FileFs`, which the servers keep their files with, depends on `compio` itself,
also under `--cfg compio_sim`. That is a second compio, which compio-sim doesn't
simulate: in a simulation, roble's files would be on the real disk. In the simulated
builds ([docs/rust/5-testing.md](../../../docs/rust/5-testing.md) §5.1), this crate
stands in for compio there: a few lines that re-export compio-dst, compio with the hooks
of compio-sim, which Oxia's crates take under the cfg.

The package is named `compio`, not `oxia-sim`, and has compio's version: cargo patches a
crate of crates.io only with one of its name, at a version that its users ask for.

[`config.toml`](config.toml) turns it on, in those builds only:

- it patches crates.io's `compio` with this crate;
- the patch changes the resolve, so the simulated builds keep a lockfile of their own,
  [`Cargo.lock`](Cargo.lock): the repository's `Cargo.lock`, and every build without
  this config, stay on compio;
- it compiles the dependencies with `opt-level = 1`, as the scenarios spend most of
  their time in them.

Every simulated recipe of the justfile passes
`--config crates/oxia-test/oxia-sim/config.toml`, from the root of the repository: before
the subcommands of cargo itself, but after the name of a plugin, such as clippy or
nextest, which wouldn't load it otherwise. `just sim-lock` regenerates the lockfile after
a change of the dependencies, and CI checks that it is current. Don't run cargo in this
directory: `Cargo.lock` isn't that of this crate alone, and cargo would write it again.

## When it goes

This directory goes away once roble builds on compio-dst under `--cfg compio_sim` by
itself, as fanwal and grpc-compio do. Its newest release, 0.3.5, doesn't yet.

Only the `opt-level = 1` of the dependencies stays then: as a profile of the root
`Cargo.toml`, `[profile.sim]`, which inherits `dev`, with
`[profile.sim.package."*"]`, which the simulated recipes build with.
