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

use std::io::Write;
use std::net::{TcpListener as StdListener, TcpStream as StdStream};
use std::sync::Arc;

use compio_tls::TlsConnector;
use compio_tls::rustls::{ServerConfig, ServerConnection};

use super::*;
use crate::rpc::http1::Connection;
use crate::security::TlsOptions;
use crate::security::tests::TempDir;

/// A peer that closes its connection without TLS's `close_notify` ends the
/// reads, as Go's TLS reports the end of the connection; a record that
/// doesn't decrypt fails the read.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_tls_io_reads_the_end_without_close_notify_and_fails_on_a_bad_record() {
    let dir = TempDir::new("tcp-tls-io");
    let server = dir
        .key_pair("server")
        .try_into_server_tls_conf()
        .unwrap()
        .unwrap();
    let ends = [
        // Closed without close_notify
        None,
        // An application record that the key of the connection didn't seal
        Some(&b"\x17\x03\x03\x00\x20not sealed with the key, at all!!"[..]),
    ];
    for end in ends {
        let read = compio::runtime::Runtime::new().unwrap().block_on(async {
            let listener = StdListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let config = Arc::clone(&server);
            let peer = std::thread::spawn(move || serve(&listener, config, end));
            let stream = TcpStream::connect(address).await.unwrap();
            let options = TlsOptions {
                enabled: Some(true),
                insecure_skip_verify: true,
                ..TlsOptions::default()
            };
            let config = options.try_into_client_tls_conf().unwrap().unwrap().config;
            let stream = TlsConnector::from(config)
                .connect("localhost", stream)
                .await
                .unwrap();
            let mut connection = Connection::new(TlsIo::new(stream));
            let read = read_to_end(&mut connection).await;
            peer.join().unwrap();
            read.map(|()| connection.buffered().to_vec())
        });
        match end {
            None => assert!(read.unwrap().is_empty()),
            Some(_) => assert_eq!(read.unwrap_err().kind(), io::ErrorKind::InvalidData),
        }
    }
}

/// Accepts a connection of `listener` with TLS, then writes `end` on it, if
/// any, below TLS, and closes it without `close_notify`.
fn serve(listener: &StdListener, config: Arc<ServerConfig>, end: Option<&[u8]>) {
    let (mut stream, _) = listener.accept().unwrap();
    let mut tls = ServerConnection::new(config).unwrap();
    while tls.is_handshaking() || tls.wants_write() {
        tls.complete_io(&mut stream).unwrap();
    }
    if let Some(end) = end {
        stream.write_all(end).unwrap();
    }
    drop::<StdStream>(stream);
}

async fn read_to_end(connection: &mut Connection<TlsIo>) -> io::Result<()> {
    while connection.fill().await? {}
    Ok(())
}
