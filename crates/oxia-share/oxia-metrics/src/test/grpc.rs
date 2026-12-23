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

use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::gather;

#[test]
fn test_register_pre_initializes_series() {
    let service = "replication.OxiaLogReplication";
    register(service);

    let text = gather();
    let of_service = |name: &str| -> Vec<&str> {
        let service = format!("grpc_service=\"{service}\"");
        text.lines()
            .filter(|line| line.starts_with(&format!("{name}{{")) && line.contains(&service))
            .collect()
    };
    for (name, help) in [
        ("grpc_server_started_total", SERVER_NAMES.started_help),
        ("grpc_server_msg_sent_total", SERVER_NAMES.sent_help),
        ("grpc_server_msg_received_total", SERVER_NAMES.received_help),
    ] {
        assert!(text.contains(&format!("# HELP {name} {help}\n")), "{name}");
        let series = of_service(name);
        assert_eq!(series.len(), 3, "{name}");
        assert!(series.iter().all(|line| line.ends_with(" 0")), "{series:?}");
    }
    let handled = of_service("grpc_server_handled_total");
    assert_eq!(handled.len(), 3 * NUM_CODES);
    assert!(handled.iter().any(|line| {
        line.contains("grpc_code=\"DataLoss\"")
            && line.contains("grpc_method=\"SendSnapshot\"")
            && line.contains("grpc_type=\"client_stream\"")
    }));
    assert!(of_service("grpc_client_started_total").is_empty());
}

#[test]
fn test_split_method_name() {
    assert_eq!(split_method_name("/EmptyCall"), ("unknown", "unknown"));
    let method = "/io.oxia.proto.v1.OxiaClient/Write";
    let expected = ("io.oxia.proto.v1.OxiaClient", "Write");
    assert_eq!(split_method_name(method), expected);
}

#[test]
fn test_method_metrics_debug() {
    let metrics = method_metrics(true, CallType::Unary, "/test/Debug");
    let debug = format!("{metrics:?}");
    assert!(debug.starts_with("MethodMetrics { labels: ["), "{debug}");
    assert!(debug.contains("Debug"), "{debug}");
}

#[test]
#[cfg(not(target_env = "msvc"))]
fn test_method_metrics_count_without_allocating() {
    let method = "/test/Allocations";
    method_metrics(false, CallType::Unary, method).handled_with(Code::Ok);

    let (n, ()) = allocated_bytes(|| {
        let metrics = method_metrics(false, CallType::Unary, method);
        metrics.started();
        metrics.received();
        metrics.sent();
        metrics.handled_with(Code::Ok);
    });

    assert_eq!(n, 0);
}
