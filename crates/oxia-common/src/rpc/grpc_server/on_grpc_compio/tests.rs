use std::future::poll_fn;
use std::net::{Ipv4Addr, SocketAddr};

use bytes::Bytes;
use compio::net::TcpStream;
use h2::SendStream;
use h2::client::SendRequest;
use oxia_runtime::Runtime;
use tokio::sync::Semaphore;

use super::*;
use crate::rpc::grpc::{Code, Status};
use crate::rpc::grpc_server::GrpcServer;
use crate::rpc::grpc_server::tests::{
    Echo, OK, answer, calls, frame, go_calls, grpc_request, play,
};
use crate::rpc::tcp::TcpIo;

/// The answers to the calls of the Go oracle, and to those that it didn't
/// script, read as those of their tables do, but for the calls whose deadline
/// passes.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: real compio, h2 fixtures or a sleep")]
fn test_on_grpc_compio_answers_as_grpc_go() {
    Runtime::block_on_compio(|runtime| async move {
        let server = start(&runtime, Echo::new(&runtime)).await;
        let port = server.port();
        let mut checks = Vec::new();
        for (name, steps, expected) in go_calls().into_iter().chain(calls()) {
            let past_deadline = PAST_DEADLINE.iter().find(|(call, _)| *call == name);
            let expected = past_deadline.map_or(expected, |(_, answer)| answer);
            let on_task = runtime.clone();
            checks.push(runtime.spawn(async move {
                let requests = connect(&on_task, port).await;
                let answer = play(&on_task, &requests, steps).await;
                assert_eq!(as_read(&answer), as_read(expected), "{name}");
            }));
        }
        for check in checks {
            check.await;
        }
    })
    .unwrap();
}

/// The answers to the calls whose deadline passes: their status, where grpc-go
/// resets them with `CANCEL`. A client has the deadline too, and reads the same
/// error from both.
#[rustfmt::skip]
const PAST_DEADLINE: [(&str, &str); 3] = [
    ("deadline mid-call",
     r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="4" grpc-message="" END_STREAM] RST_STREAM[NO_ERROR] |"#),
    ("deadline mid-call, half-closed",
     r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="4" grpc-message="" END_STREAM] |"#),
    ("deadline after headers",
     r#"HEADERS[:status="200" content-type="application/grpc"] DATA[0000000000] HEADERS[grpc-status="4" grpc-message="" END_STREAM] RST_STREAM[NO_ERROR] |"#),
];

/// A handler that doesn't read holds its client back after a window of 65,535
/// bytes, which the router relies on (D44): the window of a message goes back
/// when the handler takes it, and not before.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: real compio, h2 fixtures or a sleep")]
fn test_on_grpc_compio_holds_the_window_of_unread_messages() {
    Runtime::block_on_compio(|runtime| async move {
        let service = Rc::new(Turns(Semaphore::new(0)));
        let server = start(&runtime, Rc::clone(&service)).await;
        let requests = connect(&runtime, server.port()).await;
        let mut requests = requests.ready().await.unwrap();
        let request = grpc_request("/test.Turns/Count", &[]);
        let (response, mut send) = requests.send_request(request, false).unwrap();
        // A message of 40,000 bytes, then 12,000 empty ones
        let data = [frame(0, 40_000, &[0; 40_000]), vec![0; 60_000]].concat();
        let data = Bytes::from(data);
        send.reserve_capacity(data.len());
        assert_eq!(window(&mut send).await, 65_535);
        send.send_data(data.slice(..65_535), false).unwrap();
        let more = window(&mut send);
        let held = runtime.timeout(Duration::from_secs(1), more).await;
        assert!(held.is_err(), "{held:?}");

        service.0.add_permits(1);
        assert_eq!(window(&mut send).await, data.len() - 65_535);
        send.send_data(data.slice(65_535..), true).unwrap();
        service.0.add_permits(12_001);
        let count = Bytes::from("12001");
        assert_eq!(answer(response).await, (vec![count], OK.to_owned()));
    })
    .unwrap();
}

/// Counts the messages of a request, and takes each one, and then their end,
/// when the test adds a permit.
struct Turns(Semaphore);

impl Service for Turns {
    async fn call<'a>(&'a self, mut call: Call<'a>) -> Status {
        let mut count = 0;
        loop {
            self.0.acquire().await.unwrap().forget();
            if call.requests.next().await.unwrap().is_none() {
                break;
            }
            count += 1;
        }
        let count = Bytes::from(count.to_string());
        call.responses.send(count).await.unwrap();
        Status::new(Code::Ok, "")
    }
}

/// An answer as a client reads it, from the log of its frames: the messages
/// that one DATA frame holds are as good as in a frame each, and the texts of
/// the statuses that the transport answers with itself are its own (D46).
fn as_read(log: &str) -> String {
    let mut read = log.replace("] DATA[", "");
    for status in [
        r#"grpc-status="8""#,
        r#"grpc-status="13""#,
        r#"grpc-status="4""#,
    ] {
        if let Some((start, rest)) = read.split_once(status) {
            let (_, end) = rest.split_once(" END_STREAM").unwrap();
            read = format!("{start}{status} END_STREAM{end}");
        }
    }
    read
}

/// The window that the server gives the client for the rest of its request,
/// once there is some.
async fn window(send: &mut SendStream<Bytes>) -> usize {
    poll_fn(|cx| send.poll_capacity(cx)).await.unwrap().unwrap()
}

/// Starts a server of `service` on TCP, as the data server does.
async fn start<S: Service>(runtime: &Runtime, service: Rc<S>) -> GrpcServer {
    GrpcServer::start(runtime, "test", "127.0.0.1:0", service, None, None)
        .await
        .unwrap()
}

/// Connects h2's client to the server on `port`.
async fn connect(runtime: &Runtime, port: u16) -> SendRequest<Bytes> {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let stream = TcpStream::connect(address).await.unwrap();
    let (requests, connection) = h2::client::handshake(TcpIo::new(stream)).await.unwrap();
    runtime
        .spawn(async move {
            let _ = connection.await;
        })
        .detach();
    requests
}
