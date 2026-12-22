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

/// The value of the counter `name` of Oxia's metrics, as the Prometheus
/// endpoint of a server would give it (e.g. `oxia_server_kv_read_errors_count_total`),
/// summed over all its labels. The metrics are those of the process, which
/// every server of every simulated cluster shares: a scenario compares two
/// reads around the step that it checks, while nothing else runs in the
/// process, as under cargo-nextest.
#[must_use]
pub fn counter(name: &str) -> u64 {
    compio_sim::outside_simulation(oxia_metrics::gather)
        .lines()
        .filter(|line| {
            line.strip_prefix(name)
                .is_some_and(|rest| rest.starts_with(['{', ' ']))
        })
        .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        .map(|value| value as u64)
        .sum()
}
