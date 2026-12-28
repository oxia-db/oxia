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

//! The metrics of the gRPC calls, as Go's `common/rpc/grpcmetrics`, under the
//! names of go-grpc-prometheus: what the server and the client count of each
//! method, by its type, service and method, and how its calls end, by code.
//!
//! The counters of a method are those of the thread that makes or serves its
//! calls: each core has its own, which add up to the series of the method.

use std::cell::{Cell, OnceCell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::service::{CallInfo, CallObserver, CallSpan, CallType};
use oxia_error::{Code, Status, code_name};
use oxia_proto::services::{self, find_call_type};

use crate::{Counter, KeyValue, Unit, new_counter};

/// The `grpc_type` label of a method, as Go's `rpcType`.
fn type_label(call_type: CallType) -> &'static str {
    match call_type {
        CallType::ClientStreaming => "client_stream",
        CallType::ServerStreaming => "server_stream",
        CallType::BidiStreaming => "bidi_stream",
        _ => "unary",
    }
}

/// Counts the calls of a server or of a client, as Go's interceptors do: those
/// of the methods that Oxia's services have.
#[derive(Debug, Clone, Copy)]
pub enum GoMetrics {
    /// Of a server: the calls to the methods that its services know. The others
    /// aren't counted, as grpc-go's interceptors don't see them.
    Server,
    /// Of a client. A unary call is counted as a whole: its request as sent,
    /// even if it reaches no server, and its response once the call ends with
    /// `OK`. A call that is dropped before it ends counts as started, and not as
    /// handled, as Go counts the end of a stream when a receive gives it.
    Client,
}

/// The counters of the method of a call, until it ends.
#[derive(Debug)]
pub struct MetricsSpan {
    /// None for a call that isn't counted.
    metrics: Option<Rc<MethodMetrics>>,
    client: bool,
    /// Whether the messages are counted with the start and the end of the call,
    /// and not as they go.
    whole: bool,
    /// Whether the client dropped the call before it ended.
    dropped: Cell<bool>,
}

impl MetricsSpan {
    /// The counters of the messages that are counted as they go.
    fn of_messages(&self) -> Option<&MethodMetrics> {
        self.metrics.as_deref().filter(|_| !self.whole)
    }
}

impl CallObserver for GoMetrics {
    type Span = MetricsSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> MetricsSpan {
        let (client, call_type) = match self {
            GoMetrics::Server => (false, call.call_type()),
            GoMetrics::Client => (true, find_call_type(call.path())),
        };
        let whole = client && call_type == Some(CallType::Unary);
        let metrics = call_type.map(|call_type| method_metrics(client, call_type, call.path()));
        if let Some(metrics) = &metrics {
            metrics.started();
            if whole {
                metrics.sent();
            }
        }
        MetricsSpan {
            metrics,
            client,
            whole,
            dropped: Cell::new(false),
        }
    }
}

impl CallSpan for MetricsSpan {
    fn on_message_received(&self) {
        if let Some(metrics) = self.of_messages() {
            metrics.received();
        }
    }

    fn on_message_sent(&self) {
        if let Some(metrics) = self.of_messages() {
            metrics.sent();
        }
    }

    fn on_cancel(&self) {
        self.dropped.set(self.client);
    }

    fn on_end(self, status: &Status, _: Duration) {
        let Some(metrics) = self.metrics.filter(|_| !self.dropped.get()) else {
            return;
        };
        if self.whole && status.code() == Code::Ok {
            metrics.received();
        }
        metrics.handled_with(status.code());
    }
}

/// The codes that a call ends with, from `OK` to `Unauthenticated`.
const NUM_CODES: usize = Code::Unauthenticated as usize + 1;

/// The names of the counters of a side, without `_total`, which the exporter
/// adds, and their help.
struct SideNames {
    started: &'static str,
    handled: &'static str,
    msg_received: &'static str,
    msg_sent: &'static str,
    started_help: &'static str,
    handled_help: &'static str,
    received_help: &'static str,
    sent_help: &'static str,
}

static SERVER_NAMES: SideNames = SideNames {
    started: "grpc_server_started",
    started_help: "Total number of RPCs started on the server.",
    handled: "grpc_server_handled",
    handled_help: "Total number of RPCs completed on the server, regardless of success or failure.",
    msg_received: "grpc_server_msg_received",
    received_help: "Total number of RPC stream messages received on the server.",
    msg_sent: "grpc_server_msg_sent",
    sent_help: "Total number of gRPC stream messages sent by the server.",
};

static CLIENT_NAMES: SideNames = SideNames {
    started: "grpc_client_started",
    started_help: "Total number of RPCs started on the client.",
    handled: "grpc_client_handled",
    handled_help: "Total number of RPCs completed by the client, regardless of success or failure.",
    msg_received: "grpc_client_msg_received",
    received_help: "Total number of RPC stream messages received by the client.",
    msg_sent: "grpc_client_msg_sent",
    sent_help: "Total number of gRPC stream messages sent by the client.",
};

/// The counters of a method, on one side, of the thread that made them, as
/// Go's `methodMetrics`.
struct MethodMetrics {
    labels: [KeyValue; 3],
    names: &'static SideNames,
    started: Counter,
    received: Counter,
    sent: Counter,
    /// The counter of each code, made when a call first ends with it, as Go
    /// exports a code once it is counted.
    handled: [OnceCell<Counter>; NUM_CODES],
}

impl std::fmt::Debug for MethodMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MethodMetrics")
            .field("labels", &self.labels)
            .finish_non_exhaustive()
    }
}

impl MethodMetrics {
    fn new(client: bool, call_type: CallType, full_method: &str) -> Self {
        let names = if client { &CLIENT_NAMES } else { &SERVER_NAMES };
        let (service, method) = split_method_name(full_method);
        let labels = [
            KeyValue::new("grpc_type", type_label(call_type)),
            KeyValue::new("grpc_service", service.to_owned()),
            KeyValue::new("grpc_method", method.to_owned()),
        ];
        let counter = |name, help| new_counter(name, help, Unit::NONE, &labels);
        MethodMetrics {
            started: counter(names.started, names.started_help),
            received: counter(names.msg_received, names.received_help),
            sent: counter(names.msg_sent, names.sent_help),
            handled: Default::default(),
            labels,
            names,
        }
    }

    /// Counts a call that starts.
    #[inline]
    fn started(&self) {
        self.started.inc();
    }

    /// Counts a message that the call received.
    #[inline]
    fn received(&self) {
        self.received.inc();
    }

    /// Counts a message that the call sent.
    #[inline]
    fn sent(&self) {
        self.sent.inc();
    }

    /// Counts a call that ended with `code`, as Go's `handledWith`.
    #[inline]
    fn handled_with(&self, code: Code) {
        self.handled(code).inc();
    }

    fn handled(&self, code: Code) -> &Counter {
        self.handled[code as usize].get_or_init(|| {
            let mut labels = self.labels.to_vec();
            labels.push(KeyValue::new("grpc_code", code_name(code)));
            let names = self.names;
            new_counter(names.handled, names.handled_help, Unit::NONE, &labels)
        })
    }
}

/// The methods of a thread, on each side, by their full name, and each with
/// its counters by type: the type is the method's, but for a call that names
/// it wrongly.
type Methods = HashMap<String, [Option<Rc<MethodMetrics>>; 4]>;

thread_local! {
    static METHODS: RefCell<[Methods; 2]> = RefCell::default();
}

/// The counters of `full_method` of the thread, on the client's side or the
/// server's, as Go's `getMethodMetrics`. It allocates only the first time the
/// thread sees the method.
fn method_metrics(client: bool, call_type: CallType, full_method: &str) -> Rc<MethodMetrics> {
    METHODS.with_borrow_mut(|methods| {
        let methods = &mut methods[usize::from(client)];
        let by_type = match methods.get_mut(full_method) {
            Some(by_type) => by_type,
            None => methods.entry(full_method.to_owned()).or_default(),
        };
        Rc::clone(
            by_type[call_type as usize]
                .get_or_insert_with(|| Rc::new(MethodMetrics::new(client, call_type, full_method))),
        )
    })
}

/// Makes the series of the methods of `service` on the server's side, as Go's
/// `Register`: they are exported at zero before any call, with each code.
pub fn register_metrics(service: &str) {
    let methods = services::METHODS
        .iter()
        .filter(|(method, _)| split_method_name(method).0 == service);
    for &(full_method, call_type) in methods {
        let metrics = method_metrics(false, call_type, full_method);
        for code in 0..NUM_CODES {
            metrics.handled(Code::from_i32(code as i32));
        }
    }
}

/// The service and the method of `/<service>/<method>`, as Go's
/// `splitMethodName`: `unknown` for both without a slash between them.
fn split_method_name(full_method: &str) -> (&str, &str) {
    let full_method = full_method.strip_prefix('/').unwrap_or(full_method);
    full_method
        .split_once('/')
        .unwrap_or(("unknown", "unknown"))
}

#[cfg(test)]
#[path = "test/grpc.rs"]
mod tests;
