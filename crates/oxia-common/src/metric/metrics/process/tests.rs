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

use std::time::{SystemTime, UNIX_EPOCH};

use super::*;
use crate::metric::gather;

const FAMILIES: [(&str, &str, &str); 9] = [
    (
        "process_cpu_seconds_total",
        "counter",
        "Total user and system CPU time spent in seconds.",
    ),
    (
        "process_max_fds",
        "gauge",
        "Maximum number of open file descriptors.",
    ),
    (
        "process_network_receive_bytes_total",
        "counter",
        "Number of bytes received by the process over the network.",
    ),
    (
        "process_network_transmit_bytes_total",
        "counter",
        "Number of bytes sent by the process over the network.",
    ),
    (
        "process_open_fds",
        "gauge",
        "Number of open file descriptors.",
    ),
    (
        "process_resident_memory_bytes",
        "gauge",
        "Resident memory size in bytes.",
    ),
    (
        "process_start_time_seconds",
        "gauge",
        "Start time of the process since unix epoch in seconds.",
    ),
    (
        "process_virtual_memory_bytes",
        "gauge",
        "Virtual memory size in bytes.",
    ),
    (
        "process_virtual_memory_max_bytes",
        "gauge",
        "Maximum amount of virtual memory available in bytes.",
    ),
];

#[test]
fn test_add_families_as_go() {
    let text = gather();

    let has_proc = std::path::Path::new("/proc/self/stat").exists();
    let mut values = std::collections::BTreeMap::new();
    for (name, kind, help) in FAMILIES {
        let family = format!("# HELP {name} {help}\n# TYPE {name} {kind}\n{name} ");
        let from_limits = matches!(name, "process_max_fds" | "process_virtual_memory_max_bytes");
        match text.find(&family) {
            Some(at) => {
                assert!(has_proc || from_limits, "{name} without /proc in:\n{text}");
                let value = text[at + family.len()..].lines().next().unwrap();
                values.insert(name, value.parse::<f64>().unwrap());
            }
            None => assert!(!has_proc && !from_limits, "missing {name} in:\n{text}"),
        }
    }
    assert!(values["process_max_fds"] > 0.0);
    assert!(values["process_virtual_memory_max_bytes"] > 0.0);
    if !has_proc {
        assert_eq!(values.len(), 2, "{values:?}");
        return;
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    assert!(values["process_cpu_seconds_total"] >= 0.0);
    assert!(values["process_open_fds"] > 0.0);
    assert!(values["process_open_fds"] <= values["process_max_fds"]);
    assert!(values["process_resident_memory_bytes"] > 0.0);
    assert!(values["process_virtual_memory_bytes"] >= values["process_resident_memory_bytes"]);
    assert!(values["process_network_receive_bytes_total"] >= 0.0);
    assert!(values["process_network_transmit_bytes_total"] >= 0.0);
    let start = values["process_start_time_seconds"];
    assert!(start <= now + 1.0 && start > now - 3600.0, "{start} {now}");
}

#[test]
fn test_family_leaves_out_a_value_not_read() {
    let family = family("process_open_fds", "", MetricType::GAUGE, None);

    assert!(family.is_none());
}

#[test]
fn test_parse_stat() {
    let stat =
        "42 (a) b) R 1 2 3 4 5 6 7 8 9 10 150 75 0 0 20 0 8 0 1234 5678 90 18446744073709551615";

    let stat = parse_stat(stat).unwrap();

    assert_eq!(stat.cpu_seconds, 2.25);
    assert_eq!(stat.start_ticks, 1234.0);
    assert_eq!(stat.virtual_bytes, 5678.0);
    assert_eq!(stat.resident_pages, 90.0);
}

#[test]
fn test_parse_stat_refuses_a_malformed_stat() {
    assert!(parse_stat("42 a R 1").is_none());
    assert!(parse_stat("42 (a) R 1 2 3").is_none());
    assert!(parse_stat("42 (a) R 1 2 3 4 5 6 7 8 9 10 x 75 0 0 20 0 8 0 1234 5678 90").is_none());
}

/// Each field that the metrics read refuses the stat on its own: the CPU
/// times, the start, the virtual size and the resident pages.
#[test]
fn test_parse_stat_refuses_each_field_that_isnt_a_number() {
    let fields = "R 1 2 3 4 5 6 7 8 9 10 150 75 0 0 20 0 8 0 1234 5678 90";
    for at in [11, 12, 19, 20, 21] {
        let mut malformed: Vec<&str> = fields.split(' ').collect();
        malformed[at] = "x";
        let stat = format!("42 (a) {}", malformed.join(" "));

        assert!(parse_stat(&stat).is_none(), "field {at}: {stat}");
    }
}

#[test]
fn test_parse_boot_time() {
    assert_eq!(
        parse_boot_time("cpu 1 2 3\nbtime 1700000000\nprocesses 9\n"),
        Some(1_700_000_000.0)
    );
    assert_eq!(parse_boot_time("cpu 1 2 3\n"), None);
    assert_eq!(parse_boot_time("btime x\n"), None);
}

#[test]
fn test_parse_netstat() {
    let netstat = "TcpExt: SyncookiesSent InOctets\nTcpExt: 1 2\n\
                   IpExt: InNoRoutes InOctets OutOctets\nIpExt: 0 300 400\n";

    assert_eq!(parse_netstat(netstat), Some((300.0, 400.0)));
    assert_eq!(parse_netstat("TcpExt: A\nTcpExt: 1\n"), Some((0.0, 0.0)));
}

#[test]
fn test_parse_netstat_refuses_a_malformed_netstat() {
    assert_eq!(parse_netstat("IpExt: InOctets\n"), None);
    assert_eq!(parse_netstat("IpExt: InOctets OutOctets\nIpExt: 1\n"), None);
    assert_eq!(parse_netstat("IpExt: InOctets\nIpExt: x\n"), None);
}
