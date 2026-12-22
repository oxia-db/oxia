#!/usr/bin/env bash
# The docs of the crates (F): docs/rust and CLAUDE.md. Each edit replaces a
# literal text, so running it again changes nothing.
set -euo pipefail
. "$(dirname "$0")/../lib.sh"

p=docs/rust/implementation-plan.md
replace_text $p '| `oxia-common` | What both servers use, as `common` and `oxiad/common` are in Go. The `rpc` module: gRPC over HTTP/2 on compio, both sides, with TLS, authentication, keep-alive and the frames of [routing](3-routing.md) §4. Metrics, failpoints, options. The admin client, which lives in this repository (D33); this crate is proposed for it ([the coordinator and the rest](6-coordinator.md) §6.2). | Yes |' \
'| `oxia-error`, `oxia-key`, `oxia-checksum`, `oxia-backoff`, `oxia-yaml` | What everything uses, as `common` is in Go, in a crate per function: the statuses of the calls and the errors of the protocol; the keys (their encodings and order, hash, escaping and checks); the checksum of the log'"'"'s records and the database'"'"'s batches; the backoff of the retries; the reading of the configuration files. | Yes |
| `oxia-tls`, `oxia-config`, `oxia-logging`, `oxia-http`, `oxia-metrics`, `oxia-auth`, `oxia-rpc` | TLS; the options of the servers; their logger; listening on TCP, the TCP and TLS streams, and HTTP/1.1; the metrics and `/metrics`; the authentication of the calls; gRPC over HTTP/2 on compio, both sides, with keep-alive and the frames of [routing](3-routing.md) §4. The admin client, which lives in this repository (D33), is proposed as a crate of its own ([the coordinator and the rest](6-coordinator.md) §6.2). | Yes |
| `oxia-wal` | A shard'"'"'s log ([architecture](2-architecture.md) §4). | Yes |
| `oxia-db` | A shard'"'"'s database on roble ([architecture](2-architecture.md) §5), with the features that the shards negotiate. | Yes |'
replace_text $p '| `oxia-dataserver` | The data server. The `wal` module, a shard'"'"'s log ([architecture](2-architecture.md) §4). The `db` module, a shard'"'"'s database on roble ([architecture](2-architecture.md) §5). Shards with' \
'| `oxia-dataserver` | The data server: shards with'
replace_text $p '| `oxia-integration` | The end-to-end tests on compio-sim: the simulated cluster, its faults and its checkers ([testing](5-testing.md) §5). | No |' \
'| `oxia-integration` | The end-to-end tests on compio-sim: the simulated cluster, its faults and its checkers ([testing](5-testing.md) §5). | No |
| `oxia-compat` | The ledger of the Go tests ([testing](5-testing.md) §2), checked by a test, and the tests of compatibility with Go across crates. | No |'
replace_text $p 'A module
becomes a crate of its own only when something asks for it: a user outside its crate,
build times, or a decision to publish it alone.' 'A module
becomes a crate of its own only when something asks for it: a user outside its crate,
build times, or a decision to publish it alone. The build times asked for the crates
above: a change anywhere rebuilt the whole data server and its 90,000 lines of tests in
one unit. There is no common crate: each crate is named after its function, and the
crates form layers, each using only the ones above it (foundation, infrastructure,
storage, the server, the binaries).'

a=docs/rust/2-architecture.md
replace_text $a '| `oxia-common`, `rpc` |' '| `oxia-rpc`, with `oxia-auth`, `oxia-tls` and `oxia-http` |'
replace_text $a '| `oxia-dataserver`, `wal` |' '| `oxia-wal` |'
replace_text $a '| `oxia-dataserver`, `db` |' '| `oxia-db` |'

replace_text docs/rust/6-coordinator.md 'Proposed: as a module of `oxia-common`, beside `rpc`, so that' 'Proposed: as a crate of its own, beside `oxia-rpc`, so that'
replace_text docs/rust/5-testing.md 'are interposed in `oxia-common` under the cfg (`rpc::sim_faults`)' 'are interposed in `oxia-rpc` under the cfg (`sim_faults`)'

c=CLAUDE.md
replace_text $c 'On top of the guide, the module files and the names of the API follow the conventions of grpc-compio
(its `style/api.md`), the gRPC library that the Rust servers use.
' 'On top of the guide, the module files and the names of the API follow the conventions of grpc-compio
(its `style/api.md`), the gRPC library that the Rust servers use.

### Crates

The crates are small and named after their function; there is no `common` or `utils` crate. They form layers,
each using only the ones above it ([docs/rust/implementation-plan.md](docs/rust/implementation-plan.md) §2):
- foundation: `oxia-rt`, `oxia-proto`, `oxia-error`, `oxia-key`, `oxia-checksum`, `oxia-backoff`, `oxia-yaml`;
- infrastructure: `oxia-tls`, `oxia-config`, `oxia-logging`, `oxia-http`, `oxia-metrics`, `oxia-auth`, `oxia-rpc`;
- storage: `oxia-wal`, `oxia-db`; the server: `oxia-dataserver`; the binaries: `oxia-cli`, `oxia-maelstrom`;
- tests: `oxia-compat` (the ledger of the Go tests) and `oxia-integration` (the simulation).

New code goes to the crate of its function, or to a new crate. Test fixtures that other crates'"'"' tests use compile
under the crate'"'"'s `test-util` feature, which only dev-dependencies turn on.
'
