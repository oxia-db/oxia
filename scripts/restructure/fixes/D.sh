#!/usr/bin/env bash
# Fixes after D's moves and rewrites that the path map can't express. Run from
# the repository root by restructure.sh; each edit is a no-op once applied.
set -euo pipefail
. "$(dirname "$0")/../lib.sh"
m=crates/oxia-metrics/src/metrics/metrics.rs
# The /metrics listener binds with oxia-http, as the gRPC server does.
sed -i '/^use oxia_rpc::grpc_server;$/d; s/grpc_server::bind(/oxia_http::bind(/' $m
# A doc link may not point up the DAG: oxia-http doesn't know oxia-rpc.
l=crates/oxia-http/src/listener.rs
sed -i '/^\/\/\/ \[`GrpcServer::serve`\]: oxia_rpc::grpc_server::GrpcServer::serve$/d; s/\[`GrpcServer::serve`\]/`GrpcServer::serve` (oxia-rpc)/' $l
# The test of the accept loop logs through a subscriber of its own, as the
# connection's tests do (their 10-line helper, which oxia-rpc keeps).
t=crates/oxia-metrics/src/metrics/metrics/tests.rs
if grep -q 'oxia_rpc::connection::tests::logging(' $t; then
  sed -i 's/oxia_rpc::connection::tests::logging(/logging(/' $t
  cat >> $t <<'RS'

/// Runs `run` with a subscriber that takes every log and drops it, so that the
/// fields of the logs are evaluated.
fn logging<T>(run: impl FnOnce() -> T) -> T {
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(std::io::sink)
        .finish();
    tracing::subscriber::with_default(subscriber, run)
}
RS
fi
# The tests of bind and of its helpers go with them to oxia-http; the tests of
# the gRPC server's start stay in oxia-rpc.
b=crates/oxia-rpc/src/grpc_server/listener/tests/bind.rs
n=crates/oxia-http/src/listener/tests.rs
if [ ! -f $n ]; then
  mkdir -p crates/oxia-http/src/listener
  { sed -n 1,13p $b
    cat <<'RS'

use std::net::TcpListener as StdListener;
use std::sync::{Mutex, PoisonError};

use socket2::SockRef;

use super::*;
RS
    for t in test_bind_binds_one_port_for_each_server test_bind_returns_listen_error \
      test_bind_shares_the_port_of_several_servers_only test_bind_shares_the_connections_of_the_port \
      test_is_temporary test_split_host_port test_preferred test_socket_address; do
      echo; extract $b "^fn $t[(]"
    done
    for i in '^pub[(]super[)] fn cores'; do
      echo; copy_item crates/oxia-rpc/src/grpc_server/listener/tests/fixtures.rs "$i" | sed 's/^pub(super) //'
    done
    for i in '^pub[(]super[)] fn port_of' '^pub[(]super[)] const CLIENTS' '^pub[(]super[)] fn accepted'; do
      echo; extract crates/oxia-rpc/src/grpc_server/listener/tests/fixtures.rs "$i" | sed 's/^pub(super) //'
    done
    cat <<'RS'

/// Runs `future` on a runtime of compio's, alone among the tests that bind
/// ports: in Go's order, which runs a package's tests one at a time, so that a
/// port that a test frees stays free until it checks it.
fn run<F: Future>(future: F) -> F::Output {
    let _ports = PORTS.lock().unwrap_or_else(PoisonError::into_inner);
    compio::runtime::Runtime::new().unwrap().block_on(future)
}

/// Held by each test that binds ports, while it runs.
static PORTS: Mutex<()> = Mutex::new(());
RS
  } > $n.tmp
  mv $n.tmp $n
  git add $n
  printf '\n#[cfg(test)]\nmod tests;\n' >> crates/oxia-http/src/listener.rs
fi
# oxia-http serves the other crates: what was visible in oxia-common's crate is
# its public API now (27 items; listener.rs keeps its helpers private).
sed -i -E 's/\bpub\(crate\) /pub /g; s/\bpub\(super\) (const MAX_HEAD)/pub \1/g' \
  crates/oxia-http/src/tcp.rs crates/oxia-http/src/http1/*.rs
# The items that became public need docs (missing_docs).
e=crates/oxia-http/src/http1/error.rs
grep -q '/// The connection failed.' $e || perl -0pi -e '
  s|(\n    #\[error\("\{0\}"\)\]\n    Io)|\n    /// The connection failed.$1|;
  s|(\n    #\[error\("invalid HTTP message)|\n    /// The bytes are not an HTTP/1.1 message.$1|;
  s|(\n    #\[error\("\{0\}"\)\]\n    Invalid)|\n    /// The message breaks a rule of HTTP/1.1 that the parser leaves to us.$1|;
  s|(\n    #\[error\("message head too large)|\n    /// The head is larger than the limit.$1|;
  s|(\n    #\[error\("connection closed before)|\n    /// The peer closed the connection in the middle of a message.$1|;
  s|(\n    #\[error\("length limit exceeded)|\n    /// The body is larger than the limit.$1|;
  s|(\n    #\[error\("unexpected status)|\n    /// The server answered with a status other than 200.$1|' $e
r=crates/oxia-http/src/http1/server.rs
grep -q '/// The status of the answer.' $r || perl -0pi -e '
  s|\n    pub status: StatusCode,|\n    /// The status of the answer.\n    pub status: StatusCode,|;
  s|\n    pub content_type:|\n    /// The value of its `Content-Type` header.\n    pub content_type:|;
  s|\n    pub body: Vec<u8>,|\n    /// Its body.\n    pub body: Vec<u8>,|' $r
c=crates/oxia-http/src/http1/connection.rs
grep -q '/// A connection over `io`, with nothing read yet.' $c || sed -i 's|^    pub fn new(io: I) -> Self {|    /// A connection over `io`, with nothing read yet.\n    pub fn new(io: I) -> Self {|' $c
t=crates/oxia-http/src/tcp.rs
grep -q '/// The buffered stream of `stream`.' $t || sed -i 's|^    pub fn new(stream: TcpStream) -> Self {|    /// The buffered stream of `stream`.\n    pub fn new(stream: TcpStream) -> Self {|; s|^    pub fn new(stream: TlsStream<TcpStream>) -> Self {|    /// The stream of the TLS connection `stream`.\n    pub fn new(stream: TlsStream<TcpStream>) -> Self {|' $t
l=crates/oxia-http/src/listener.rs
grep -q '/// Why the server `name` could not bind' $l || sed -i 's|^    pub fn new(name: &str|    /// Why the server `name` could not bind `bind_address`: `source`.\n    pub fn new(name: \&str|' $l
# The gRPC server's listener binds with oxia-http.
s=crates/oxia-rpc/src/grpc_server/listener/server.rs
sed -i 's/^use super::bind::bind;$/use oxia_http::{StartError, bind};/; /^use std::io;$/d' $s
sed -i '/^use std::io;$/d' crates/oxia-rpc/src/grpc_server/listener/accept.rs
b=crates/oxia-rpc/src/grpc_server/listener/tests/bind.rs
sed -i '/^use oxia_http::bind::{maps_ipv4, preferred, socket_address, split_host_port};$/d; /^use oxia_http::{bind, is_temporary};$/d; s/^use socket2::{Domain, SockRef, Socket, Type};$/use socket2::{Domain, Socket, Type};/' $b
n=crates/oxia-http/src/listener/tests.rs
grep -q '^use std::time::Duration;$' $n || sed -i 's/^use std::sync::{Mutex, PoisonError};$/use std::sync::{Mutex, PoisonError};\nuse std::time::Duration;/' $n
# Module imports that only reached the items that moved (now named by crate).
sed -i '/^use oxia_rpc::grpc;$/d' crates/oxia-dataserver/src/controller/lead/session_manager/manager.rs \
  crates/oxia-dataserver/src/controller/lead/session_manager/manager/tests.rs
sed -i '/^use oxia_rpc::grpc_server;$/d' crates/oxia-dataserver/src/server/control.rs \
  crates/oxia-dataserver/src/server/error.rs crates/oxia-dataserver/src/server/host.rs
# The gRPC server's test of its wildcard binds asks whether the system maps
# IPv4 onto IPv6 sockets: a fact of the platform that oxia-http exports.
l=crates/oxia-http/src/listener.rs
sed -i 's/^pub(super) fn maps_ipv4() -> bool {$/pub fn maps_ipv4() -> bool {/' $l
sed -i 's/^pub use self::listener::{StartError, bind, is_temporary};$/pub use self::listener::{StartError, bind, is_temporary, maps_ipv4};/' crates/oxia-http/src/lib.rs
b=crates/oxia-rpc/src/grpc_server/listener/tests/bind.rs
grep -q '^use oxia_http::maps_ipv4;$' $b || sed -i 's/^use crate::grpc_server::GrpcServer;$/use crate::grpc_server::GrpcServer;\nuse oxia_http::maps_ipv4;/' $b
# clippy's must_use_candidate, on the functions that became public
perl -0pi -e 's/(?<!#\[must_use\])\npub fn maps_ipv4\(\)/\n#[must_use]\npub fn maps_ipv4()/; s/(?<!#\[must_use\])\npub fn is_temporary\(/\n#[must_use]\npub fn is_temporary(/; s/(?<!#\[must_use\])\n    pub fn new\(name: &str/\n    #[must_use]\n    pub fn new(name: &str/' $l
perl -0pi -e 's/(\n    \/\/\/ The stream of the TLS connection `stream`.)\n    pub fn new\(stream: TlsStream/$1\n    #[must_use]\n    pub fn new(stream: TlsStream/' crates/oxia-http/src/tcp.rs
sed -i '/^use std::net::TcpListener as StdListener;$/d' crates/oxia-rpc/src/grpc_server/listener/tests/fixtures.rs
# The sim-ignore allowlist names the tests that moved to oxia-http by their file
sed -i -E 's#^crates/oxia-[a-z]+/src/(rpc/)?grpc_server/listener/tests/bind\.rs::(test_bind_binds_one_port_for_each_server|test_bind_returns_listen_error|test_bind_shares_the_port_of_several_servers_only|test_bind_shares_the_connections_of_the_port|test_is_temporary|test_split_host_port|test_preferred|test_socket_address) #crates/oxia-http/src/listener/tests.rs::\2 #' .github/scripts/rust/sim-ignore-allowlist.txt
# The public dials document their keep-alive by its constants
sed -i -E 's/^const (KEEPALIVE[A-Z_]*):/pub const \1:/' crates/oxia-http/src/tcp.rs
# The justfile skips the sim-only tests by name: in oxia-rpc, rpc:: is the crate
sed -i -E 's/(["[:space:]])rpc::grpc_server::/\1grpc_server::/g' justfile
# oxia-rpc's tests count allocations (grpcmetrics): the test allocator
if [ ! -f crates/oxia-rpc/src/allocator.rs ]; then
  cp crates/oxia-proto/src/allocator.rs crates/oxia-rpc/src/allocator.rs
  git add crates/oxia-rpc/src/allocator.rs
  printf '\n#[cfg(all(test, not(target_env = "msvc")))]\nmod allocator;\n' >> crates/oxia-rpc/src/lib.rs
fi
