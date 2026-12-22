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

//! The calls of a connection whose TCP connection breaks under them, through a
//! proxy on loopback that the test cuts.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;

use compio::net::{TcpListener, TcpStream};
use http::HeaderMap;
use oxia_rt::{JoinHandle, Runtime};

use super::fixtures::*;
use crate::grpcmetrics::RpcType;
use oxia_error::Code;

/// A connection that the network breaks fails its open calls with
/// `Unavailable`, and the next call dials again.
#[test]
fn test_connection_fails_the_call_when_the_connection_resets() {
    run(|runtime| async move {
        let fake = Fake::new();
        let server = start(&runtime, &fake).await;
        let proxy = Proxy::start(&runtime, SocketAddr::from(([127, 0, 0, 1], server.port()))).await;
        let connection = connect(&runtime, &proxy.target());
        until_answered(&runtime, &connection).await;
        let stream = connection
            .new_stream(HANG, RpcType::BidiStream, HeaderMap::new(), None)
            .await
            .unwrap();

        proxy.cut();

        let status = stream.recv_msg().await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        until_answered(&runtime, &connection).await;
        server.close().await;
    });
}

/// Forwards the connections that it accepts to a server, until cut.
struct Proxy {
    port: u16,
    // Owner: the accepting task, which adds a pipe per connection. The test
    // only drops them all, through `cut`. One thread only.
    pipes: Rc<RefCell<Vec<JoinHandle<()>>>>,
    _accepting: JoinHandle<()>,
}

impl Proxy {
    async fn start(runtime: &Runtime, server: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let pipes = Rc::new(RefCell::new(Vec::new()));
        let accepting = runtime.spawn({
            let (runtime, pipes) = (runtime.clone(), Rc::clone(&pipes));
            async move {
                while let Ok((client, _)) = listener.accept().await {
                    let server = TcpStream::connect(server).await.unwrap();
                    let pipe = runtime.spawn(async move {
                        let _ = compio::io::util::copy_bidirectional(client, server).await;
                    });
                    pipes.borrow_mut().push(pipe);
                }
            }
        });
        Proxy {
            port,
            pipes,
            _accepting: accepting,
        }
    }

    fn target(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    /// Closes the connections that it forwards: dropping a pipe's handle
    /// cancels it, which closes both of its sockets.
    fn cut(&self) {
        self.pipes.borrow_mut().clear();
    }
}
