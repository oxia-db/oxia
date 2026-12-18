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

use std::collections::BTreeMap;
use std::fs;

use rustix::param::page_size;
use rustix::process::{Resource, getrlimit};

use super::{Family, Series};

const USER_HZ: f64 = 100.0;

struct Stat {
    cpu_seconds: f64,
    start_ticks: f64,
    virtual_bytes: f64,
    resident_pages: f64,
}

pub(super) fn add_families(families: &mut BTreeMap<String, Family>) {
    let read = |path| fs::read_to_string(path).ok();
    let stat = read("/proc/self/stat").as_deref().and_then(parse_stat);
    let boot = read("/proc/stat").as_deref().and_then(parse_boot_time);
    let netstat = read("/proc/self/net/netstat")
        .as_deref()
        .and_then(parse_netstat);
    let open_fds = fs::read_dir("/proc/self/fd").ok();
    add(
        families,
        "process_cpu_seconds_total",
        "Total user and system CPU time spent in seconds.",
        "counter",
        stat.as_ref().map(|stat| stat.cpu_seconds),
    );
    add(
        families,
        "process_virtual_memory_bytes",
        "Virtual memory size in bytes.",
        "gauge",
        stat.as_ref().map(|stat| stat.virtual_bytes),
    );
    add(
        families,
        "process_resident_memory_bytes",
        "Resident memory size in bytes.",
        "gauge",
        stat.as_ref()
            .map(|stat| stat.resident_pages * page_size() as f64),
    );
    add(
        families,
        "process_start_time_seconds",
        "Start time of the process since unix epoch in seconds.",
        "gauge",
        stat.as_ref()
            .zip(boot)
            .map(|(stat, boot)| boot + stat.start_ticks / USER_HZ),
    );
    add(
        families,
        "process_open_fds",
        "Number of open file descriptors.",
        "gauge",
        open_fds.map(|fds| fds.count().saturating_sub(1) as f64),
    );
    add(
        families,
        "process_max_fds",
        "Maximum number of open file descriptors.",
        "gauge",
        Some(soft_limit(Resource::Nofile)),
    );
    add(
        families,
        "process_virtual_memory_max_bytes",
        "Maximum amount of virtual memory available in bytes.",
        "gauge",
        Some(soft_limit(Resource::As)),
    );
    add(
        families,
        "process_network_receive_bytes_total",
        "Number of bytes received by the process over the network.",
        "counter",
        netstat.map(|(received, _)| received),
    );
    add(
        families,
        "process_network_transmit_bytes_total",
        "Number of bytes sent by the process over the network.",
        "counter",
        netstat.map(|(_, sent)| sent),
    );
}

fn add(
    families: &mut BTreeMap<String, Family>,
    name: &str,
    help: &str,
    kind: &'static str,
    value: Option<f64>,
) {
    let Some(value) = value else { return };
    let series = Series {
        labels: Vec::new(),
        samples: vec![("", None, value)],
    };
    families.insert(
        name.to_owned(),
        Family {
            help: help.to_owned(),
            kind,
            series: vec![series],
        },
    );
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
mod tests;
