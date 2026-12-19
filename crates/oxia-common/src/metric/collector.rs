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

use opentelemetry::InstrumentationScope;
use opentelemetry_sdk::metrics::MetricProducer;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, Histogram, Metric, MetricData};
use prometheus::core::{Collector, Desc};
use prometheus::proto::{self, LabelPair, MetricFamily, MetricType};

use super::histogram::HistogramProducer;

/// The units that the exporter names, as `opentelemetry-prometheus` 0.33.1
/// does: any other unit adds nothing to the name.
const UNITS: &[(&str, &str)] = &[
    ("d", "days"),
    ("h", "hours"),
    ("min", "minutes"),
    ("s", "seconds"),
    ("ms", "milliseconds"),
    ("us", "microseconds"),
    ("ns", "nanoseconds"),
    ("By", "bytes"),
    ("KiBy", "kibibytes"),
    ("MiBy", "mebibytes"),
    ("GiBy", "gibibytes"),
    ("TiBy", "tibibytes"),
    ("KBy", "kilobytes"),
    ("MBy", "megabytes"),
    ("GBy", "gigabytes"),
    ("TBy", "terabytes"),
    ("B", "bytes"),
    ("KB", "kilobytes"),
    ("MB", "megabytes"),
    ("GB", "gigabytes"),
    ("TB", "terabytes"),
    ("m", "meters"),
    ("V", "volts"),
    ("A", "amperes"),
    ("J", "joules"),
    ("W", "watts"),
    ("g", "grams"),
    ("Cel", "celsius"),
    ("Hz", "hertz"),
    ("1", "ratio"),
    ("%", "percent"),
];

const PER_UNITS: &[(&str, &str)] = &[
    ("s", "second"),
    ("m", "minute"),
    ("h", "hour"),
    ("d", "day"),
    ("w", "week"),
    ("mo", "month"),
    ("y", "year"),
];

/// The units that `x/y` names as `per_y` alone.
const NOT_PER_UNITS: &[&str] = &["1", "d", "h", "min", "s", "ms", "us", "ns"];

/// nanometer's histograms, which only a `MetricProducer` gives, and which the
/// exporter, a reader that takes none, can't: named and labelled as the
/// exporter names and labels the SDK's.
#[derive(Debug, Default)]
pub(super) struct HistogramCollector(HistogramProducer);

impl Collector for HistogramCollector {
    fn desc(&self) -> Vec<&Desc> {
        Vec::new()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let scopes = self
            .0
            .produce()
            .expect("checked: nanometer's producer doesn't fail");
        scopes
            .iter()
            .flat_map(|scope| {
                let scope_labels = scope_labels(scope.scope());
                scope
                    .metrics()
                    .filter_map(move |metric| family(metric, &scope_labels))
            })
            .collect()
    }
}

/// The family of `metric`, a histogram, as the exporter gives the SDK's. None
/// for what isn't a histogram, which nanometer's producer doesn't give.
fn family(metric: &Metric, scope_labels: &[LabelPair]) -> Option<MetricFamily> {
    let metrics = match metric.data() {
        AggregatedMetrics::F64(MetricData::Histogram(data)) => metrics(data, scope_labels, |v| v),
        AggregatedMetrics::U64(MetricData::Histogram(data)) => {
            metrics(data, scope_labels, |v| v as f64)
        }
        AggregatedMetrics::I64(MetricData::Histogram(data)) => {
            metrics(data, scope_labels, |v| v as f64)
        }
        _ => return None,
    };
    let mut name = sanitize_name(metric.name());
    if let Some(suffix) = unit_suffix(metric.unit()) {
        name.push('_');
        name.push_str(&suffix);
    }
    let mut family = MetricFamily::default();
    family.set_name(name);
    family.set_help(metric.description().to_owned());
    family.set_field_type(MetricType::HISTOGRAM);
    family.set_metric(metrics);
    Some(family)
}

fn metrics<T: Copy>(
    data: &Histogram<T>,
    scope_labels: &[LabelPair],
    to_f64: impl Fn(T) -> f64,
) -> Vec<proto::Metric> {
    data.data_points()
        .map(|point| {
            let mut cumulative = 0;
            let buckets = point
                .bounds()
                .zip(point.bucket_counts())
                .map(|(bound, count)| {
                    cumulative += count;
                    let mut bucket = proto::Bucket::default();
                    bucket.set_upper_bound(bound);
                    bucket.set_cumulative_count(cumulative);
                    bucket
                })
                .collect();
            let mut histogram = proto::Histogram::default();
            histogram.set_sample_sum(to_f64(point.sum()));
            histogram.set_sample_count(point.count());
            histogram.set_bucket(buckets);
            let mut labels: Vec<_> = point
                .attributes()
                .map(|attribute| {
                    let name = sanitize_label(attribute.key.as_str());
                    label(name, attribute.value.to_string())
                })
                .collect();
            labels.sort_by(|a, b| a.name().cmp(b.name()));
            labels.extend_from_slice(scope_labels);
            let mut metric = proto::Metric::default();
            metric.set_label(labels);
            metric.set_histogram(histogram);
            metric
        })
        .collect()
}

/// The labels of `scope`, after those of a series, as the exporter gives them.
fn scope_labels(scope: &InstrumentationScope) -> Vec<LabelPair> {
    let version = scope.version().map(|v| label("otel_scope_version", v));
    let schema_url = scope
        .schema_url()
        .map(|u| label("otel_scope_schema_url", u));
    std::iter::once(label("otel_scope_name", scope.name()))
        .chain(version)
        .chain(schema_url)
        .collect()
}

fn label(name: impl Into<String>, value: impl Into<String>) -> LabelPair {
    let mut label = LabelPair::default();
    label.set_name(name.into());
    label.set_value(value.into());
    label
}

/// The suffix that the exporter adds to the name for `unit`.
fn unit_suffix(unit: &str) -> Option<String> {
    if let Some(word) = unit_word(UNITS, unit) {
        return Some(word.to_owned());
    }
    let (main, per) = unit.split_once('/')?;
    let per = unit_word(PER_UNITS, per)?;
    let main = unit_word(UNITS, main).filter(|_| !NOT_PER_UNITS.contains(&main));
    Some(match main {
        Some(main) => format!("{main}_per_{per}"),
        None => format!("per_{per}"),
    })
}

fn unit_word(words: &[(&str, &'static str)], unit: &str) -> Option<&'static str> {
    words
        .iter()
        .find(|(name, _)| *name == unit)
        .map(|(_, word)| *word)
}

fn sanitize_name(name: &str) -> String {
    let prefix = name
        .starts_with(|c: char| c.is_ascii_digit())
        .then_some('_');
    let valid = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == ':';
    prefix
        .into_iter()
        .chain(name.chars().map(|c| if valid(c) { c } else { '_' }))
        .collect()
}

fn sanitize_label(name: &str) -> String {
    let valid = |c: char| c.is_ascii_alphanumeric() || c == ':';
    name.chars()
        .map(|c| if valid(c) { c } else { '_' })
        .collect()
}

#[cfg(test)]
mod tests;
