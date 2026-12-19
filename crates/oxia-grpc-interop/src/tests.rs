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

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::rc::Rc;
use std::sync::{OnceLock, mpsc};
use std::thread;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use buffa::Message;
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_common::rpc::client_pool::ClientPool;
use oxia_common::rpc::connection::{Connection, GenericClientStream};
use oxia_common::rpc::grpc::{Code, Status, code_of};
use oxia_common::rpc::grpc_server::{Call, GrpcServer, Responses, Service};
use oxia_common::rpc::grpcmetrics::RpcType;
use oxia_common::security::TlsOptions;
use oxia_runtime::Runtime;

use crate::grpc::testing::{
    EchoStatus, Empty, Payload, PayloadType, ResponseParameters, SimpleRequest, SimpleResponse,
    StreamingInputCallRequest, StreamingInputCallResponse, StreamingOutputCallRequest,
    StreamingOutputCallResponse,
};

/// The cases of the interop spec that grpc-go's client runs, and that the Rust
/// client runs too: those that need no compression, no credentials of
/// Google's, and no load balancer.
const CASES: [&str; 14] = [
    "empty_unary",
    "large_unary",
    "client_streaming",
    "server_streaming",
    "ping_pong",
    "empty_stream",
    "timeout_on_sleeping_server",
    "cancel_after_begin",
    "cancel_after_first_response",
    "status_code_and_message",
    "special_status_message",
    "custom_metadata",
    "unimplemented_method",
    "unimplemented_service",
];

/// The cases that the Rust server fails: findings, to fix in the gRPC layer,
/// which this test then tells to take off the list.
///
/// `custom_metadata`: a `Service` can't send headers or trailers of its own,
/// so the server can't echo the client's `x-grpc-test-echo-initial` and
/// `x-grpc-test-echo-trailing-bin`.
const RUST_SERVER_FAILS: [&str; 1] = ["custom_metadata"];

/// The cases that the Rust client fails, as [`RUST_SERVER_FAILS`].
///
/// `custom_metadata`: a call's metadata goes out, but the client gives no
/// access to the headers or the trailers of the response, so it can't check
/// the echo.
const RUST_CLIENT_FAILS: [&str; 1] = ["custom_metadata"];

const TEST_SERVICE: &str = "/grpc.testing.TestService/";

type Duplex = GenericClientStream<StreamingOutputCallRequest, StreamingOutputCallResponse>;

/// The deadline of a call of a case that sets none.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

// The sizes of the spec's cases
const LARGE_REQUEST_SIZE: i32 = 271_828;
const LARGE_RESPONSE_SIZE: i32 = 314_159;
const REQUEST_SIZES: [i32; 4] = [27_182, 8, 1_828, 45_904];
const RESPONSE_SIZES: [i32; 4] = [31_415, 9, 2_653, 58_979];

const ECHO_INITIAL: &str = "x-grpc-test-echo-initial";
const ECHO_TRAILING: &str = "x-grpc-test-echo-trailing-bin";

#[test]
fn test_grpc_go_client_against_rust_server() {
    assert_rust_server_cases(false);
}

#[test]
fn test_grpc_go_client_against_rust_server_over_tls() {
    assert_rust_server_cases(true);
}

#[test]
fn test_rust_client_against_grpc_go_server() {
    assert_rust_client_cases(false);
}

#[test]
fn test_rust_client_against_grpc_go_server_over_tls() {
    assert_rust_client_cases(true);
}

/// Runs each case with grpc-go's client against a Rust server.
fn assert_rust_server_cases(tls: bool) {
    let (ports, port) = mpsc::channel();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = thread::spawn(move || {
        Runtime::block_on_compio(|runtime| async move {
            let service = Rc::new(TestService {
                runtime: runtime.clone(),
            });
            let tls = tls.then(|| server_tls().try_into_server_tls_conf().unwrap().unwrap());
            let server = GrpcServer::start(&runtime, "interop", "127.0.0.1:0", service, tls, None)
                .await
                .unwrap();
            ports.send(server.port()).unwrap();
            let _ = stopped.await;
            server.close().await;
        })
        .unwrap();
    });
    let address = format!("127.0.0.1:{}", port.recv().unwrap());
    let failed: Vec<(&str, String)> = CASES
        .iter()
        .filter_map(|&case| {
            let mut client = Command::new(go_helper());
            client.args(["client", "-addr", &address, "-case", case]);
            if tls {
                client.arg("-ca_file").arg(certs().join("ca.crt"));
            }
            let output = client.output().unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
            (!output.status.success()).then_some((case, stderr))
        })
        .collect();
    drop(stop);
    server.join().unwrap();
    let names: Vec<&str> = failed.iter().map(|(case, _)| *case).collect();
    assert_eq!(names, RUST_SERVER_FAILS, "{failed:#?}");
}

/// Runs each case with the Rust client against grpc-go's server.
fn assert_rust_client_cases(tls: bool) {
    let server = GoServer::start(tls);
    let target = format!("127.0.0.1:{}", server.port);
    let failed = Runtime::block_on_compio(|runtime| async move {
        let tls = tls.then(|| client_tls().try_into_client_tls_conf().unwrap().unwrap());
        let pool = ClientPool::new(&runtime, tls, None);
        let connection = pool.get_health_rpc(&target).unwrap();
        let mut failed = Vec::new();
        for case in CASES {
            if let Err(error) = run_case(&connection, case).await {
                failed.push((case, error));
            }
        }
        pool.close();
        failed
    })
    .unwrap();
    let names: Vec<&str> = failed.iter().map(|(case, _)| *case).collect();
    assert_eq!(names, RUST_CLIENT_FAILS, "{failed:#?}");
}

/// Runs `case` with the Rust client, as grpc-go's client does in
/// `interop/test_utils.go`.
async fn run_case(connection: &Rc<Connection>, case: &str) -> Result<(), String> {
    match case {
        "empty_unary" => {
            let response: Empty = unary(connection, "EmptyCall", &Empty::default())
                .await
                .map_err(failed)?;
            ensure(response == Empty::default(), "a response that isn't empty")
        }
        "large_unary" => {
            let request = SimpleRequest {
                response_type: PayloadType::COMPRESSABLE.into(),
                response_size: LARGE_RESPONSE_SIZE,
                payload: payload(LARGE_REQUEST_SIZE).into(),
                ..Default::default()
            };
            let response: SimpleResponse = unary(connection, "UnaryCall", &request)
                .await
                .map_err(failed)?;
            ensure_payload(&response.payload, LARGE_RESPONSE_SIZE)
        }
        "client_streaming" => {
            let stream = stream(connection, "StreamingInputCall", HeaderMap::new(), None).await?;
            for size in REQUEST_SIZES {
                let request = StreamingInputCallRequest {
                    payload: payload(size).into(),
                    ..Default::default()
                };
                stream.send(&request).await.map_err(failed)?;
            }
            let response: StreamingInputCallResponse =
                stream.close_and_recv().await.map_err(failed)?;
            let sum: i32 = REQUEST_SIZES.iter().sum();
            ensure(
                response.aggregated_payload_size == sum,
                "a wrong aggregated size",
            )
        }
        "server_streaming" => {
            let stream = stream(connection, "StreamingOutputCall", HeaderMap::new(), None).await?;
            stream
                .send(&output_request(&RESPONSE_SIZES, 0))
                .await
                .map_err(failed)?;
            stream.close_send();
            for size in RESPONSE_SIZES {
                let response = stream.recv().await.map_err(failed)?;
                ensure_output(response, size)?;
            }
            ensure_end(&stream).await
        }
        "ping_pong" => {
            let stream = stream(connection, "FullDuplexCall", HeaderMap::new(), None).await?;
            for (request, response) in REQUEST_SIZES.into_iter().zip(RESPONSE_SIZES) {
                let request = output_request(&[response], request);
                stream.send(&request).await.map_err(failed)?;
                ensure_output(stream.recv().await.map_err(failed)?, response)?;
            }
            stream.close_send();
            ensure_end(&stream).await
        }
        "empty_stream" => {
            let stream: Duplex =
                stream(connection, "FullDuplexCall", HeaderMap::new(), None).await?;
            stream.close_send();
            ensure_end(&stream).await
        }
        "timeout_on_sleeping_server" => {
            let timeout = Some(Duration::from_millis(1));
            let stream = match connection_stream(connection, "FullDuplexCall", timeout).await {
                Err(status) if status.code() == Code::DeadlineExceeded => return Ok(()),
                opened => opened.map_err(failed)?,
            };
            let stream = GenericClientStream::<_, StreamingOutputCallResponse>::new(stream);
            match stream.send(&output_request(&[], 27_182)).await {
                Err(status) if status.code() != Code::DeadlineExceeded => {
                    return Err(failed(status));
                }
                _ => {}
            }
            let received = stream.recv().await;
            let code = received.as_ref().err().map(Status::code);
            ensure(
                code == Some(Code::DeadlineExceeded),
                &format!("{received:?}, where the deadline passes"),
            )
        }
        // The client cancels a call by dropping its stream, which resets it
        // with CANCEL, as the cancel of grpc-go's context: the server sees
        // the call canceled, and the connection serves the next call
        "cancel_after_begin" => {
            let metadata = metadata(&[("key1", "value1"), ("key2", "value2")]);
            let stream = stream(connection, "StreamingInputCall", metadata, None).await?;
            drop::<GenericClientStream<StreamingInputCallRequest, Empty>>(stream);
            Box::pin(run_case(connection, "empty_unary")).await
        }
        "cancel_after_first_response" => {
            let stream = stream(connection, "FullDuplexCall", HeaderMap::new(), None).await?;
            let request = output_request(&[31_415], 27_182);
            stream.send(&request).await.map_err(failed)?;
            ensure_output(stream.recv().await.map_err(failed)?, 31_415)?;
            drop(stream);
            Box::pin(run_case(connection, "empty_unary")).await
        }
        "status_code_and_message" => {
            let message = "test status message";
            let request = SimpleRequest {
                response_status: echo_status(message).into(),
                ..Default::default()
            };
            let unary = unary::<_, SimpleResponse>(connection, "UnaryCall", &request).await;
            ensure_status(unary.err(), message)?;
            let stream = stream(connection, "FullDuplexCall", HeaderMap::new(), None).await?;
            let request = StreamingOutputCallRequest {
                response_status: echo_status(message).into(),
                ..Default::default()
            };
            stream.send(&request).await.map_err(failed)?;
            stream.close_send();
            let received: Result<Option<StreamingOutputCallResponse>, Status> = stream.recv().await;
            ensure_status(received.err(), message)
        }
        "special_status_message" => {
            let message = "\t\ntest with whitespace\r\nand Unicode BMP ☺ and non-BMP 😈\t\n";
            let request = SimpleRequest {
                response_status: echo_status(message).into(),
                ..Default::default()
            };
            let unary = unary::<_, SimpleResponse>(connection, "UnaryCall", &request).await;
            ensure_status(unary.err(), message)
        }
        "custom_metadata" => {
            let trailing = STANDARD.encode(b"\x0a\x0b\x0a\x0b\x0a\x0b");
            let metadata = metadata(&[
                (ECHO_INITIAL, "test_initial_metadata_value"),
                (ECHO_TRAILING, &trailing),
            ]);
            let request = SimpleRequest {
                response_type: PayloadType::COMPRESSABLE.into(),
                response_size: 1,
                payload: payload(1).into(),
                ..Default::default()
            };
            let response = connection
                .invoke(
                    &format!("{TEST_SERVICE}UnaryCall"),
                    request.encode_to_bytes(),
                    metadata.clone(),
                    Some(CALL_TIMEOUT),
                )
                .await
                .map_err(failed)?;
            let response =
                SimpleResponse::decode_from_slice(&response).map_err(|e| e.to_string())?;
            ensure_payload(&response.payload, 1)?;
            let stream = stream(connection, "FullDuplexCall", metadata, None).await?;
            stream
                .send(&output_request(&[1], 1))
                .await
                .map_err(failed)?;
            ensure_output(stream.recv().await.map_err(failed)?, 1)?;
            stream.close_send();
            ensure_end(&stream).await?;
            Err(
                "the client gives no access to the headers or trailers of a response, to check \
                 the echo of the metadata"
                    .to_owned(),
            )
        }
        "unimplemented_method" => {
            let response =
                unary::<_, Empty>(connection, "UnimplementedCall", &Empty::default()).await;
            let code = response.err().map(|status| status.code());
            ensure(
                code == Some(Code::Unimplemented),
                "a code other than Unimplemented",
            )
        }
        "unimplemented_service" => {
            let response = connection.invoke(
                "/grpc.testing.UnimplementedService/UnimplementedCall",
                Empty::default().encode_to_bytes(),
                HeaderMap::new(),
                Some(CALL_TIMEOUT),
            );
            let code = response.await.err().map(|status| status.code());
            ensure(
                code == Some(Code::Unimplemented),
                "a code other than Unimplemented",
            )
        }
        case => Err(format!("unknown case {case}")),
    }
}

/// The test service, as grpc-go's `interop.NewTestServer`, without the
/// metadata that it echoes, which a `Service` can't send.
struct TestService {
    runtime: Runtime,
}

impl Service for TestService {
    fn grpc_compio_router<T: Service>(
        service: &Rc<T>,
        mut server: grpc_compio::transport::Server,
    ) -> grpc_compio::transport::Router {
        server.add_service(oxia_common::rpc::grpc_server::Named::<T, TestServiceName>::new(service))
    }

    async fn call<'a>(&'a self, call: Call<'a>) -> Status {
        match self.serve(call).await {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(status) => status,
        }
    }
}

impl TestService {
    async fn serve(&self, call: Call<'_>) -> Result<(), Status> {
        let method = call.method().to_owned();
        let Call {
            mut requests,
            mut responses,
            ..
        } = call;
        let Some(name) = method.strip_prefix(TEST_SERVICE) else {
            let service = method
                .trim_start_matches('/')
                .split('/')
                .next()
                .unwrap_or("");
            let message = format!("unknown service {service}");
            return Err(Status::new(Code::Unimplemented, message));
        };
        match name {
            "EmptyCall" => {
                decode::<Empty>(&requests.single().await?)?;
                responses.send(Empty::default().encode_to_bytes()).await
            }
            "UnaryCall" => {
                let request = decode::<SimpleRequest>(&requests.single().await?)?;
                echo(&request.response_status)?;
                let response = SimpleResponse {
                    payload: new_payload(request.response_size)?.into(),
                    ..Default::default()
                };
                responses.send(response.encode_to_bytes()).await
            }
            "StreamingOutputCall" => {
                let request = decode(&requests.single().await?)?;
                self.respond(&mut responses, &request).await
            }
            "StreamingInputCall" => {
                let mut sum = 0;
                while let Some(message) = requests.next().await? {
                    let request = decode::<StreamingInputCallRequest>(&message)?;
                    sum += request.payload.body.len();
                }
                let response = StreamingInputCallResponse {
                    aggregated_payload_size: i32::try_from(sum).unwrap(),
                    ..Default::default()
                };
                responses.send(response.encode_to_bytes()).await
            }
            "FullDuplexCall" => {
                while let Some(message) = requests.next().await? {
                    let request = decode::<StreamingOutputCallRequest>(&message)?;
                    echo(&request.response_status)?;
                    self.respond(&mut responses, &request).await?;
                }
                Ok(())
            }
            "HalfDuplexCall" => {
                let mut buffered = Vec::new();
                while let Some(message) = requests.next().await? {
                    buffered.push(decode::<StreamingOutputCallRequest>(&message)?);
                }
                for request in &buffered {
                    self.respond(&mut responses, request).await?;
                }
                Ok(())
            }
            _ => {
                let message = format!("unknown method {name} for service grpc.testing.TestService");
                Err(Status::new(Code::Unimplemented, message))
            }
        }
    }

    /// Sends the responses that `request` asks for, each after its interval.
    async fn respond(
        &self,
        responses: &mut Responses<'_>,
        request: &StreamingOutputCallRequest,
    ) -> Result<(), Status> {
        for parameters in &request.response_parameters {
            if parameters.interval_us > 0 {
                let interval = u64::try_from(parameters.interval_us).unwrap();
                self.runtime.sleep(Duration::from_micros(interval)).await;
            }
            let response = StreamingOutputCallResponse {
                payload: new_payload(parameters.size)?.into(),
                ..Default::default()
            };
            responses.send(response.encode_to_bytes()).await?;
        }
        Ok(())
    }
}

/// The status that `status` asks the server to end the call with, if any.
fn echo(status: &EchoStatus) -> Result<(), Status> {
    match status.code {
        0 => Ok(()),
        code => Err(Status::new(
            code_of(code.unsigned_abs()),
            status.message.clone(),
        )),
    }
}

fn new_payload(size: i32) -> Result<Payload, Status> {
    let size = usize::try_from(size).map_err(|_| {
        let message = format!("requested a response with invalid length {size}");
        Status::new(Code::Unknown, message)
    })?;
    Ok(Payload {
        r#type: PayloadType::COMPRESSABLE.into(),
        body: vec![0; size],
        ..Default::default()
    })
}

fn decode<M: Message>(message: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(message).map_err(|error| {
        let message = format!("grpc: error unmarshalling request: {error}");
        Status::new(Code::Internal, message)
    })
}

/// Calls the unary `method` of the test service.
async fn unary<Req: Message, Res: Message>(
    connection: &Rc<Connection>,
    method: &str,
    request: &Req,
) -> Result<Res, Status> {
    let method = format!("{TEST_SERVICE}{method}");
    let response = connection
        .invoke(
            &method,
            request.encode_to_bytes(),
            HeaderMap::new(),
            Some(CALL_TIMEOUT),
        )
        .await?;
    Ok(Res::decode_from_slice(&response).unwrap())
}

/// Opens a stream of `method` of the test service.
async fn stream<Req: Message, Res: Message>(
    connection: &Rc<Connection>,
    method: &str,
    metadata: HeaderMap,
    timeout: Option<Duration>,
) -> Result<GenericClientStream<Req, Res>, String> {
    let method = format!("{TEST_SERVICE}{method}");
    let stream = connection
        .new_stream(
            &method,
            rpc_type(&method),
            metadata,
            timeout.or(Some(CALL_TIMEOUT)),
        )
        .await
        .map_err(failed)?;
    Ok(GenericClientStream::new(stream))
}

async fn connection_stream(
    connection: &Rc<Connection>,
    method: &str,
    timeout: Option<Duration>,
) -> Result<oxia_common::rpc::connection::ClientStream, Status> {
    let method = format!("{TEST_SERVICE}{method}");
    connection
        .new_stream(&method, rpc_type(&method), HeaderMap::new(), timeout)
        .await
}

/// How the requests and the responses of `method` of the test service stream.
fn rpc_type(method: &str) -> RpcType {
    let name = method.strip_prefix(TEST_SERVICE).unwrap_or(method);
    RpcType::of(
        matches!(
            name,
            "StreamingInputCall" | "FullDuplexCall" | "HalfDuplexCall"
        ),
        matches!(
            name,
            "StreamingOutputCall" | "FullDuplexCall" | "HalfDuplexCall"
        ),
    )
}

fn payload(size: i32) -> Payload {
    Payload {
        r#type: PayloadType::COMPRESSABLE.into(),
        body: vec![0; usize::try_from(size).unwrap()],
        ..Default::default()
    }
}

fn output_request(response_sizes: &[i32], request_size: i32) -> StreamingOutputCallRequest {
    StreamingOutputCallRequest {
        response_type: PayloadType::COMPRESSABLE.into(),
        response_parameters: response_sizes
            .iter()
            .map(|&size| ResponseParameters {
                size,
                ..Default::default()
            })
            .collect(),
        payload: payload(request_size).into(),
        ..Default::default()
    }
}

fn echo_status(message: &str) -> EchoStatus {
    EchoStatus {
        code: 2,
        message: message.to_owned(),
        ..Default::default()
    }
}

fn metadata(pairs: &[(&str, &str)]) -> HeaderMap {
    pairs
        .iter()
        .map(|&(name, value)| {
            (
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            )
        })
        .collect()
}

fn failed(status: Status) -> String {
    status.to_string()
}

fn ensure(condition: bool, otherwise: &str) -> Result<(), String> {
    if condition {
        Ok(())
    } else {
        Err(otherwise.to_owned())
    }
}

fn ensure_payload(payload: &Payload, size: i32) -> Result<(), String> {
    ensure(
        payload.r#type.as_known() == Some(PayloadType::COMPRESSABLE)
            && payload.body.len() == usize::try_from(size).unwrap(),
        &format!(
            "a payload of {} bytes, where {size} are asked for",
            payload.body.len()
        ),
    )
}

fn ensure_output(response: Option<StreamingOutputCallResponse>, size: i32) -> Result<(), String> {
    let response = response.ok_or("the end of the response, where a message is due")?;
    ensure_payload(&response.payload, size)
}

async fn ensure_end<Req: Message>(
    stream: &GenericClientStream<Req, StreamingOutputCallResponse>,
) -> Result<(), String> {
    let end = stream.recv().await.map_err(failed)?;
    ensure(end.is_none(), "a message, where the response ends")
}

fn ensure_status(status: Option<Status>, message: &str) -> Result<(), String> {
    let expected = Status::new(Code::Unknown, message);
    ensure(
        status.as_ref() == Some(&expected),
        &format!("{status:?}, where {expected:?} is due"),
    )
}

/// The `grpcinterop` binary, which the first test builds.
fn go_helper() -> &'static Path {
    static HELPER: OnceLock<PathBuf> = OnceLock::new();
    HELPER.get_or_init(|| {
        let helper = Path::new(env!("OUT_DIR")).join("grpcinterop");
        let built = Command::new("go")
            .args(["build", "-o"])
            .arg(&helper)
            .arg(".")
            .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("grpcinterop"))
            // A module of its own, outside the workspace of the Go code
            .env("GOWORK", "off")
            .status()
            .expect("go is on the PATH");
        assert!(built.success(), "go build of grpcinterop: {built}");
        helper
    })
}

/// The certificates of the Go tests of TLS, whose server's are for 127.0.0.1.
fn certs() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/security/certs")
}

fn server_tls() -> TlsOptions {
    TlsOptions {
        cert_file: certs().join("peer.crt").to_str().unwrap().to_owned(),
        key_file: certs().join("peer.key").to_str().unwrap().to_owned(),
        ..Default::default()
    }
}

fn client_tls() -> TlsOptions {
    TlsOptions {
        enabled: Some(true),
        trusted_ca_file: certs().join("ca.crt").to_str().unwrap().to_owned(),
        ..Default::default()
    }
}

/// grpc-go's test server, run by `grpcinterop`, until it is dropped.
struct GoServer {
    child: Child,
    port: u16,
}

impl GoServer {
    fn start(tls: bool) -> GoServer {
        let mut server = Command::new(go_helper());
        server.arg("server");
        if tls {
            let tls = server_tls();
            server.args(["-cert_file", &tls.cert_file, "-key_file", &tls.key_file]);
        }
        let mut child = server
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let port = line
            .trim()
            .strip_prefix("port ")
            .and_then(|port| port.parse().ok())
            .unwrap_or_else(|| panic!("grpcinterop server printed {line:?}"));
        GoServer { child, port }
    }
}

impl Drop for GoServer {
    fn drop(&mut self) {
        // Its standard input closes, and it stops
        drop(self.child.stdin.take());
        let _ = self.child.wait();
    }
}

oxia_common::grpc_service_names!(TestServiceName = "grpc.testing.TestService",);
