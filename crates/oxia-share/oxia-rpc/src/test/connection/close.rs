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

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::io;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use http::HeaderMap;

use super::fixtures::*;
use crate::connection::{Connection, ConnectionFailureCallback};
use oxia_error::{Code, Status};
use oxia_metrics::grpc::RpcType;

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

/// A server that answers that it isn't serving breaks the connection at the
/// first check, which tells its callback once and stops the checks.
#[test]
fn test_connection_health_check_disconnects_from_a_server_not_serving() {
    run(|runtime| async move {
        let fake = Fake::new();
        fake.health.set(Health::NotServing);
        let server = start(&runtime, &fake).await;
        let target = format!("127.0.0.1:{}", server.port());
        let failures = Rc::new(RefCell::new(Vec::new()));
        let on_failure: ConnectionFailureCallback = {
            let failures = Rc::clone(&failures);
            Rc::new(move |target| failures.borrow_mut().push(target.to_owned()))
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

        until(&runtime, || !failures.borrow().is_empty()).await;

        assert_eq!(*failures.borrow(), [target]);
        connection.close();
        server.close().await;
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
        assert_eq!(status.code(), Code::Cancelled, "{status}");
        let closing = Status::new(Code::Cancelled, "grpc: the client connection is closing");
        assert_eq!(
            format!("{:?}", invoke(&connection, UNARY).await.unwrap_err()),
            format!("{closing:?}")
        );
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
        assert_eq!(status.code(), Code::Cancelled, "{status}");
        server.close().await;
    });
}

/// A server without the health service stops the checks, and keeps the
/// connection: the test waits for the log of the stop, which is the only
/// trace that the check leaves.
#[test]
fn test_connection_health_check_stops_when_the_server_does_not_implement_it() {
    run(|runtime| async move {
        let fake = Fake::new();
        fake.health.set(Health::Unimplemented);
        let server = start(&runtime, &fake).await;
        let target = format!("127.0.0.1:{}", server.port());
        let logs = Logs::default();
        let _logs = logs.capture();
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

        until(&runtime, || {
            logs.text()
                .contains("Connection health ping is unsupported")
        })
        .await;

        assert!(!failed.get());
        assert_eq!(invoke(&connection, UNARY).await.unwrap(), Bytes::new());
        connection.close();
        server.close().await;
    });
}

/// Polls `future` once.
async fn poll_once<F: Future + Unpin>(mut future: F) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(Pin::new(&mut future).poll(cx))).await
}

/// The logs of this thread, from the debug level, while the guard of
/// [`Logs::capture`] lives.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    fn capture(&self) -> tracing::subscriber::DefaultGuard {
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer({
                let logs = self.clone();
                move || logs.clone()
            })
            .finish();
        tracing::subscriber::set_default(subscriber)
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

impl io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
