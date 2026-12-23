// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::net::{Ipv4Addr, TcpListener};
use std::rc::Rc;

use oxia_rt::Runtime;
use roble::FileFs;

use crate::option::Options;
use crate::rpc::rpc_provider::tests::FakeReplicationRpc;
use crate::slots::Server;

pub(super) fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).unwrap();
}

/// Whether no server listens on `ports`.
pub(super) fn are_free(ports: [u16; 2]) -> bool {
    let mut ports = ports.iter();
    ports.all(|&port| TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok())
}

/// A server whose leaders panic as they call a follower.
pub(super) async fn start_panicking(options: Options) -> Server<FileFs, FakeReplicationRpc> {
    let started = Server::start_with_rpc(options, FileFs, |_, _| {
        let rpc = FakeReplicationRpc::default();
        *rpc.get_replicate_stream.borrow_mut() =
            Box::new(|follower| panic!("the call of {follower}"));
        Rc::new(rpc)
    });
    started.await.unwrap()
}
