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

//! A fake API server: enough of Kubernetes for the provider, over HTTP/1.1 and TLS, with the resource
//! versions, the conflicts and the watches of the real one, and the failures that a test asks for.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use compio::BufResult;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};
use compio_tls::{TlsAcceptor, TlsStream};
use oxia_async::{CancellationToken, Tasks};
use oxia_rt::{sleep, timeout};
use oxia_tls::TlsOptions;
use oxia_tls::tests::{Authority, TempDir};
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::kubernetes::{ApiServer, KubernetesConfig};

/// The namespace of the tests.
pub(in crate::kubernetes) const NAMESPACE: &str = "ns";
const CONFIG_MAPS: &str = "/api/v1/namespaces/ns/configmaps";
const LEASES: &str = "/apis/coordination.k8s.io/v1/namespaces/ns/leases";

/// The fake, on a port of its own.
pub(in crate::kubernetes) struct FakeApi {
    pub server: ApiServer,
    pub dir: TempDir,
    state: Rc<State>,
    tasks: Tasks,
}

/// What a test has the fake answer instead.
#[derive(Clone)]
pub(in crate::kubernetes) enum Fault {
    /// A status, with a body.
    Answer(u16, &'static str),
    /// Nothing, until the client goes away.
    Hang,
    /// The end of the connection.
    Cut,
}

type Faults = Box<dyn Fn(&str) -> Option<Fault>>;

#[derive(Default)]
struct State {
    /// The objects by their paths.
    objects: RefCell<BTreeMap<String, Value>>,
    version: Cell<u32>,
    /// What the watches send: the path of the object, and the event, or nothing to end the watch.
    events: RefCell<Vec<(String, Option<String>)>>,
    event_added: Notify,
    faults: RefCell<Option<Faults>>,
    /// Each request, such as `GET /api/v1/..`.
    requests: RefCell<Vec<String>>,
    token: RefCell<String>,
}

struct Request {
    method: String,
    /// The path, without the query.
    path: String,
    query: String,
    /// The whole head.
    head: String,
    body: Value,
}

impl FakeApi {
    pub async fn start() -> Self {
        let dir = TempDir::new("kubernetes");
        let authority = Authority::new("kubernetes");
        let (certificate, key) = authority.issue("kubernetes", &["127.0.0.1"]);
        let tls = TlsOptions {
            cert_file: dir.write("tls.crt", &certificate),
            key_file: dir.write("tls.key", &key),
            ..TlsOptions::default()
        };
        let mut tls = (*tls.try_into_server_tls_conf().unwrap().unwrap()).clone();
        tls.alpn_protocols.clear();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = ApiServer {
            address: format!("https://{}", listener.local_addr().unwrap()),
            ca_file: dir.write("ca.crt", &authority.pem),
            token_file: dir.write("token", "secret\n").into(),
        };
        let state = Rc::new(State::default());
        state.token.replace("secret".to_owned());
        let tasks = Tasks::new(CancellationToken::new());
        tasks.spawn(accept(
            tasks.ctx().clone(),
            listener,
            TlsAcceptor::from(std::sync::Arc::new(tls)),
            Rc::clone(&state),
        ));
        Self {
            server,
            dir,
            state,
            tasks,
        }
    }

    /// Ends the fake, once its connections have ended. A test ends its clients before.
    pub async fn close(&self) {
        self.tasks.close().await;
    }

    /// Replaces the token that the requests must have.
    pub fn set_token(&self, token: &str) {
        self.state.token.replace(token.to_owned());
    }

    /// Has `faults` say what happens to each request from now on, by its method and its path.
    pub fn fail(&self, faults: impl Fn(&str) -> Option<Fault> + 'static) {
        self.state.faults.replace(Some(Box::new(faults)));
    }

    /// Answers each request again.
    pub fn heal(&self) {
        self.state.faults.replace(None);
    }

    /// The requests so far that start with `prefix`.
    pub fn requests(&self, prefix: &str) -> usize {
        let requests = self.state.requests.borrow();
        requests
            .iter()
            .filter(|request| request.starts_with(prefix))
            .count()
    }

    /// Stores a `ConfigMap`, as `kubectl apply` does.
    pub fn put_config_map(&self, name: &str, data: Value) {
        let object = json!({"metadata": {"name": name}, "data": data});
        self.state.put(&format!("{CONFIG_MAPS}/{name}"), object);
    }

    /// Deletes a `ConfigMap`, as `kubectl delete` does.
    pub fn delete_config_map(&self, name: &str) {
        self.state.delete(&format!("{CONFIG_MAPS}/{name}"));
    }

    /// The `ConfigMap` `name`, or null.
    pub fn config_map(&self, name: &str) -> Value {
        self.state.get(&format!("{CONFIG_MAPS}/{name}"))
    }

    /// Stores a Lease, with `spec`.
    pub fn put_lease(&self, name: &str, spec: Value) {
        let object = json!({"metadata": {"name": name, "labels": {"app": "oxia"}}, "spec": spec});
        self.state.put(&format!("{LEASES}/{name}"), object);
    }

    /// Deletes a Lease.
    pub fn delete_lease(&self, name: &str) {
        self.state.delete(&format!("{LEASES}/{name}"));
    }

    /// The Lease `name`, or null.
    pub fn lease(&self, name: &str) -> Value {
        self.state.get(&format!("{LEASES}/{name}"))
    }

    /// Sends `line` to the watches of the `ConfigMap` `name`, or ends them.
    pub fn send_event(&self, name: &str, line: Option<&str>) {
        let path = format!("{CONFIG_MAPS}/{name}");
        self.state.add_event(path, line.map(str::to_owned));
    }
}

/// The configuration of the tests.
pub(in crate::kubernetes) fn config() -> KubernetesConfig {
    KubernetesConfig {
        namespace: NAMESPACE.to_owned(),
        status_name: "status".to_owned(),
        config_name: "config".to_owned(),
    }
}

/// Waits until `condition` holds.
pub(in crate::kubernetes) async fn eventually(condition: impl Fn() -> bool) {
    let waited = timeout(Duration::from_secs(10), async {
        while !condition() {
            sleep(Duration::from_millis(5)).await;
        }
    });
    waited.await.expect("the condition holds within 10 s");
}

impl State {
    fn get(&self, path: &str) -> Value {
        self.objects.borrow().get(path).cloned().unwrap_or_default()
    }

    /// Stores `object` with a new version, and returns it as it is stored.
    fn put(&self, path: &str, mut object: Value) -> Value {
        self.version.set(self.version.get() + 1);
        object["metadata"]["resourceVersion"] = json!(self.version.get().to_string());
        let last = self
            .objects
            .borrow_mut()
            .insert(path.to_owned(), object.clone());
        let kind = if last.is_none() { "ADDED" } else { "MODIFIED" };
        self.add_event(path.to_owned(), Some(event(kind, &object)));
        object
    }

    fn delete(&self, path: &str) {
        let object = self.objects.borrow_mut().remove(path).unwrap();
        self.add_event(path.to_owned(), Some(event("DELETED", &object)));
    }

    fn add_event(&self, path: String, event: Option<String>) {
        self.events.borrow_mut().push((path, event));
        self.event_added.notify_waiters();
    }

    /// Answers `request` as the API server does: a status and a body.
    fn answer(&self, request: &Request) -> (u16, Value) {
        let bearer = format!("authorization: Bearer {}\r\n", self.token.borrow());
        if !request.head.contains(&bearer) {
            return refused(401, "Unauthorized");
        }
        let stored = self.get(&request.path);
        let version = &request.body["metadata"]["resourceVersion"];
        let outdated = !version.is_null() && *version != stored["metadata"]["resourceVersion"];
        let (status, object) = match request.method.as_str() {
            "GET" if stored.is_null() => return refused(404, "not found"),
            "GET" => (200, stored),
            "POST" => {
                let name = request.body["metadata"]["name"].as_str().unwrap();
                let path = format!("{}/{name}", request.path);
                if !self.get(&path).is_null() {
                    return refused(409, "already exists");
                }
                assert!(
                    version.is_null(),
                    "an object that is created has no version"
                );
                (201, self.put(&path, request.body.clone()))
            }
            // An apply creates the object that is missing, whatever its version
            "PATCH" if stored.is_null() => (201, self.put(&request.path, request.body.clone())),
            "PATCH" | "PUT" if outdated => return refused(409, "the object has been modified"),
            "PATCH" => {
                assert_eq!(request.query, "fieldManager=oxia-coordinator&force=true");
                assert!(
                    request
                        .head
                        .contains("content-type: application/apply-patch+yaml\r\n")
                );
                let mut object = stored.clone();
                for (key, value) in request.body["data"].as_object().unwrap() {
                    object["data"][key] = value.clone();
                }
                object["metadata"]["annotations"] = request.body["metadata"]["annotations"].clone();
                // One that changes nothing isn't a change: the version stays
                if object == stored {
                    (200, stored)
                } else {
                    (200, self.put(&request.path, object))
                }
            }
            "PUT" if stored.is_null() => return refused(404, "not found"),
            "PUT" => (200, self.put(&request.path, request.body.clone())),
            method => panic!("no {method} is expected"),
        };
        // As PartialObjectMetadata
        if request.head.contains("as=PartialObjectMetadata") {
            return (status, json!({"metadata": object["metadata"]}));
        }
        (status, object)
    }
}

fn event(kind: &str, object: &Value) -> String {
    json!({"type": kind, "object": {"metadata": object["metadata"]}}).to_string()
}

fn refused(status: u16, message: &str) -> (u16, Value) {
    (
        status,
        json!({"kind": "Status", "code": status, "message": message}),
    )
}

async fn accept(ctx: CancellationToken, listener: TcpListener, tls: TlsAcceptor, state: Rc<State>) {
    let connections = Tasks::new(ctx.child_token());
    while let Some(accepted) = ctx.run_until_cancelled(listener.accept()).await {
        let (tls, state, ctx) = (tls.clone(), Rc::clone(&state), connections.ctx().clone());
        connections.spawn(async move {
            // A client that doesn't trust the certificate goes away
            if let Ok(mut stream) = tls.accept(accepted.unwrap().0).await {
                let _ = ctx.run_until_cancelled(serve(&mut stream, &state)).await;
                let _ = stream.shutdown().await;
            }
        });
    }
    connections.close().await;
}

/// Serves the requests of a connection, one after the other, until the client goes away.
async fn serve(stream: &mut TlsStream<TcpStream>, state: &State) -> Option<()> {
    let mut received = Vec::new();
    loop {
        let request = read_request(stream, &mut received).await?;
        let line = format!("{} {}", request.method, request.path);
        state.requests.borrow_mut().push(line.clone());
        let fault = state
            .faults
            .borrow()
            .as_ref()
            .and_then(|faults| faults(&line));
        match fault {
            Some(Fault::Answer(status, body)) => respond(stream, status, body).await?,
            Some(Fault::Hang) => {
                read_more(stream, &mut received).await?;
            }
            Some(Fault::Cut) => return None,
            None if request.query.starts_with("watch=true") => {
                watch(stream, state, &request).await?
            }
            None => {
                let (status, body) = state.answer(&request);
                respond(stream, status, &body.to_string()).await?;
            }
        }
    }
}

/// Sends the events of the `ConfigMap` that `request` watches, until one ends the watch.
async fn watch(stream: &mut TlsStream<TcpStream>, state: &State, request: &Request) -> Option<()> {
    let name = request
        .query
        .split("metadata.name%3D")
        .nth(1)?
        .split('&')
        .next()?;
    let path = format!("{}/{name}", request.path);
    let mut next = state.events.borrow().len();
    write(
        stream,
        "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n".to_owned(),
    )
    .await?;
    let stored = state.get(&path);
    if !stored.is_null() {
        write_line(stream, &event("ADDED", &stored)).await?;
    }
    loop {
        let added = state.event_added.notified();
        let event = state.events.borrow().get(next).cloned();
        let Some((of, event)) = event else {
            added.await;
            continue;
        };
        next += 1;
        if of != path {
            continue;
        }
        match event {
            Some(line) => write_line(stream, &line).await?,
            None => return write(stream, "0\r\n\r\n".to_owned()).await,
        }
    }
}

/// Writes `line` in two chunks, as the API server may.
async fn write_line(stream: &mut TlsStream<TcpStream>, line: &str) -> Option<()> {
    let (first, second) = line.split_at(line.len() / 2);
    write(stream, format!("{:x}\r\n{first}\r\n", first.len())).await?;
    write(stream, format!("{:x}\r\n{second}\n\r\n", second.len() + 1)).await
}

async fn respond(stream: &mut TlsStream<TcpStream>, status: u16, body: &str) -> Option<()> {
    let length = body.len();
    let response = format!("HTTP/1.1 {status} Status\r\ncontent-length: {length}\r\n\r\n{body}");
    write(stream, response).await
}

async fn write(stream: &mut TlsStream<TcpStream>, text: String) -> Option<()> {
    stream.write_all(text.into_bytes()).await.0.ok()?;
    stream.flush().await.ok()
}

async fn read_more(stream: &mut TlsStream<TcpStream>, received: &mut Vec<u8>) -> Option<()> {
    let BufResult(read, buffer) = stream.read(Vec::with_capacity(16 * 1024)).await;
    received.extend(buffer);
    (read.ok()? > 0).then_some(())
}

async fn read_request(
    stream: &mut TlsStream<TcpStream>,
    received: &mut Vec<u8>,
) -> Option<Request> {
    let end = loop {
        if let Some(end) = received.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
            break end + 4;
        }
        read_more(stream, received).await?;
    };
    let head = String::from_utf8(received.drain(..end).collect()).unwrap();
    let length = head.split("content-length: ").nth(1);
    let length = length.map_or(0, |rest| {
        rest.split("\r\n").next().unwrap().parse().unwrap()
    });
    while received.len() < length {
        read_more(stream, received).await?;
    }
    let body: Vec<u8> = received.drain(..length).collect();
    let mut line = head.split(' ');
    let (method, url) = (line.next()?.to_owned(), line.next()?);
    let (path, query) = url.split_once('?').unwrap_or((url, ""));
    Some(Request {
        method,
        path: path.to_owned(),
        query: query.to_owned(),
        body: serde_json::from_slice(&body).unwrap_or_default(),
        head,
    })
}
