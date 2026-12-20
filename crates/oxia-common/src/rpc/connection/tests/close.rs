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

use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use http::HeaderMap;

use super::fixtures::*;
use crate::rpc::connection::{Connection, ConnectionFailureCallback};
use crate::rpc::grpc::{Code, Status};
use crate::rpc::grpcmetrics::RpcType;

#[test]
fn test_connection_drop_stops_the_health_checks() {
    run(|runtime| async move {
        let fake = Fake::new();
        let server = start(&runtime, &fake).await;
        let target = format!("127.0.0.1:{}", server.port());
        let connection = Connection::with_health_config(
            &runtime,
            &target,
            None,
            None,
            Rc::new(|_| {}),
            Duration::from_millis(10),
            Duration::from_secs(1),
        )
        .unwrap();
        let weak = Rc::downgrade(&connection);
        drop(connection);
        runtime.sleep(Duration::from_millis(50)).await;
        assert!(weak.upgrade().is_none());
        server.close().await;
    });
}

/// As Go's `TestConnectionCloseStopsHealthPingInFlight`: closing the
/// connection stops the health loop while a ping is in flight, without
/// counting the cancelled ping as a failure.
#[test]
fn test_connection_close_stops_health_ping_in_flight() {
    run(|runtime| async move {
        let fake = Fake::new();
        fake.health.set(Health::Blocking);
        let server = start(&runtime, &fake).await;
        let target = format!("127.0.0.1:{}", server.port());
        let failed = Rc::new(Cell::new(false));
        let on_failure: ConnectionFailureCallback = {
            let failed = Rc::clone(&failed);
            Rc::new(move |_| failed.set(true))
        };
        let connection = Connection::with_health_config(
            &runtime,
            &target,
            None,
            None,
            on_failure,
            Duration::from_millis(1),
            Duration::from_secs(3600),
        )
        .unwrap();
        until(&runtime, || fake.events().contains(&"check".to_owned())).await;
        connection.close();
        until(&runtime, || {
            fake.events().contains(&"check ended".to_owned())
        })
        .await;
        runtime.sleep(Duration::from_millis(10)).await;
        assert!(!failed.get());
        drop(server);
    });
}

#[test]
fn test_connection_close_fails_the_calls() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let stream = connection
            .new_stream(BIDI, RpcType::BidiStream, HeaderMap::new(), None)
            .await
            .unwrap();
        connection.close();
        connection.close();
        // The code: grpc-compio's message isn't grpc-go's
        let status = stream.recv_msg().await.unwrap_err();
        assert_eq!(status.code(), Code::Canceled, "{status}");
        let closing = Status::new(Code::Canceled, "grpc: the client connection is closing");
        assert_eq!(invoke(&connection, UNARY).await, Err(closing));
        server.close().await;
    });
}

#[test]
fn test_connection_close_while_dialing_fails_the_call() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let invoked = invoke(&connection, UNARY);
        let mut invoked = pin!(invoked);
        assert!(poll_once(invoked.as_mut()).await.is_pending());
        connection.close();
        let status = invoked.await.unwrap_err();
        assert_eq!(status.code(), Code::Canceled, "{status}");
        server.close().await;
    });
}

/// Polls `future` once.
async fn poll_once<F: Future + Unpin>(mut future: F) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(Pin::new(&mut future).poll(cx))).await
}
