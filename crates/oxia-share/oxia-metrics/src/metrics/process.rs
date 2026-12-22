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

//! The metrics of the process, as client_golang's process collector gives
//! them to Go's `/metrics`: under its names, with its help and types, and no
//! labels, read from `/proc` as Go reads them.

use std::fs;

use prometheus::core::{Collector, Desc};
use prometheus::proto::{self, MetricFamily, MetricType};
use rustix::param::page_size;
use rustix::process::{Resource, getrlimit};

const USER_HZ: f64 = 100.0;

/// The families of the process: name, help and type.
const FAMILIES: [(&str, &str, MetricType); 9] = [
    (
        "process_cpu_seconds_total",
        "Total user and system CPU time spent in seconds.",
        MetricType::COUNTER,
    ),
    (
        "process_virtual_memory_bytes",
        "Virtual memory size in bytes.",
        MetricType::GAUGE,
    ),
    (
        "process_resident_memory_bytes",
        "Resident memory size in bytes.",
        MetricType::GAUGE,
    ),
    (
        "process_start_time_seconds",
        "Start time of the process since unix epoch in seconds.",
        MetricType::GAUGE,
    ),
    (
        "process_open_fds",
        "Number of open file descriptors.",
        MetricType::GAUGE,
    ),
    (
        "process_max_fds",
        "Maximum number of open file descriptors.",
        MetricType::GAUGE,
    ),
    (
        "process_virtual_memory_max_bytes",
        "Maximum amount of virtual memory available in bytes.",
        MetricType::GAUGE,
    ),
    (
        "process_network_receive_bytes_total",
        "Number of bytes received by the process over the network.",
        MetricType::COUNTER,
    ),
    (
        "process_network_transmit_bytes_total",
        "Number of bytes sent by the process over the network.",
        MetricType::COUNTER,
    ),
];

struct Stat {
    cpu_seconds: f64,
    start_ticks: f64,
    virtual_bytes: f64,
    resident_pages: f64,
}

/// The collector of the metrics of the process, which reads them at each
/// collection.
#[derive(Debug)]
pub(super) struct ProcessCollector {
    descs: Vec<Desc>,
}

impl Default for ProcessCollector {
    fn default() -> Self {
        let descs = FAMILIES.iter().map(|(name, help, _)| {
            let desc = Desc::new(
                (*name).to_owned(),
                (*help).to_owned(),
                Vec::new(),
                Default::default(),
            );
            desc.expect("checked: the names and the help are valid")
        });
        ProcessCollector {
            descs: descs.collect(),
        }
    }
}

impl Collector for ProcessCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let values = values();
        FAMILIES
            .iter()
            .zip(values)
            .filter_map(|((name, help, kind), value)| family(name, help, *kind, value))
            .collect()
    }
}

/// The values of [`FAMILIES`], in their order: None for one not read.
fn values() -> [Option<f64>; 9] {
    let read = |path| fs::read_to_string(path).ok();
    let stat = read("/proc/self/stat").as_deref().and_then(parse_stat);
    let boot = read("/proc/stat").as_deref().and_then(parse_boot_time);
    let netstat = read("/proc/self/net/netstat")
        .as_deref()
        .and_then(parse_netstat);
    let open_fds = fs::read_dir("/proc/self/fd").ok();
    [
        stat.as_ref().map(|stat| stat.cpu_seconds),
        stat.as_ref().map(|stat| stat.virtual_bytes),
        stat.as_ref()
            .map(|stat| stat.resident_pages * page_size() as f64),
        stat.as_ref()
            .zip(boot)
            .map(|(stat, boot)| boot + stat.start_ticks / USER_HZ),
        open_fds.map(|fds| fds.count().saturating_sub(1) as f64),
        Some(soft_limit(Resource::Nofile)),
        Some(soft_limit(Resource::As)),
        netstat.map(|(received, _)| received),
        netstat.map(|(_, sent)| sent),
    ]
}

/// The family of one series without labels, or None without a value.
fn family(name: &str, help: &str, kind: MetricType, value: Option<f64>) -> Option<MetricFamily> {
    let value = value?;
    let mut metric = proto::Metric::default();
    if kind == MetricType::COUNTER {
        let mut counter = proto::Counter::default();
        counter.set_value(value);
        metric.set_counter(counter);
    } else {
        let mut gauge = proto::Gauge::default();
        gauge.set_value(value);
        metric.set_gauge(gauge);
    }
    let mut family = MetricFamily::default();
    family.set_name(name.to_owned());
    family.set_help(help.to_owned());
    family.set_field_type(kind);
    family.set_metric(vec![metric]);
    Some(family)
}

fn parse_stat(stat: &str) -> Option<Stat> {
    let (_, fields) = stat.rsplit_once(')')?;
    let fields: Vec<&str> = fields.split_whitespace().collect();
    let field = |at: usize| fields.get(at)?.parse::<u64>().ok();
    Some(Stat {
        cpu_seconds: (field(11)? + field(12)?) as f64 / USER_HZ,
        start_ticks: field(19)? as f64,
        virtual_bytes: field(20)? as f64,
        resident_pages: field(21)? as f64,
    })
}

fn parse_boot_time(stat: &str) -> Option<f64> {
    stat.lines()
        .find_map(|line| line.strip_prefix("btime "))?
        .trim()
        .parse()
        .ok()
}

fn parse_netstat(netstat: &str) -> Option<(f64, f64)> {
    let mut lines = netstat.lines();
    let (mut received, mut sent) = (0.0, 0.0);
    while let Some(names) = lines.next() {
        let values = lines.next()?;
        let names: Vec<&str> = names.split(' ').collect();
        let values: Vec<&str> = values.split(' ').collect();
        if names.len() != values.len() {
            return None;
        }
        for (name, value) in names.iter().zip(&values).skip(1) {
            let value: f64 = value.parse().ok()?;
            match (names[0], *name) {
                ("IpExt:", "InOctets") => received = value,
                ("IpExt:", "OutOctets") => sent = value,
                _ => {}
            }
        }
    }
    Some((received, sent))
}

fn soft_limit(resource: Resource) -> f64 {
    getrlimit(resource).current.unwrap_or(u64::MAX) as f64
}

#[cfg(test)]
#[path = "../test/metrics/process.rs"]
mod tests;
