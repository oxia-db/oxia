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

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use opentelemetry::{Key, KeyValue, Value};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, Gauge, Histogram, Metric, MetricData, ResourceMetrics, Sum,
};
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{
    InstrumentKind, ManualReader, Pipeline, SdkMeterProvider, Temporality,
};

use super::histogram::HistogramProducer;

/// The provider that Oxia's metrics, and roble's, are recorded through, as Go's
/// global meter provider: one per process.
pub fn meter_provider() -> &'static SdkMeterProvider {
    &PIPELINE.provider
}

/// The metrics of the process, in the text format of Prometheus, as Go's
/// promhttp handler serves them on `/metrics`.
pub fn gather() -> String {
    let mut metrics = ResourceMetrics::default();
    // Fails only once the provider is shut down, which it never is
    let _ = PIPELINE.reader.collect(&mut metrics);
    encode(&metrics)
}

struct Collection {
    provider: SdkMeterProvider,
    reader: Arc<ManualReader>,
}

static PIPELINE: LazyLock<Collection> = LazyLock::new(|| {
    let reader = Arc::new(
        ManualReader::builder()
            .with_producer(HistogramProducer::default())
            .build(),
    );
    let provider = SdkMeterProvider::builder()
        .with_reader(SharedReader(Arc::clone(&reader)))
        .with_resource(resource())
        .build();
    Collection { provider, reader }
});

/// The resource of the process, which `target_info` gives: as Go's, it names
/// an unknown service after its executable, unless `OTEL_SERVICE_NAME` names it.
fn resource() -> Resource {
    let resource = Resource::builder().build();
    let unknown = resource
        .get(&Key::from_static_str("service.name"))
        .is_none_or(|name| name.as_str() == "unknown_service");
    let executable = std::env::current_exe().ok();
    let executable = executable.as_ref().and_then(|path| path.file_name());
    match executable {
        Some(executable) if unknown => {
            let name = format!("unknown_service:{}", executable.to_string_lossy());
            Resource::builder().with_service_name(name).build()
        }
        _ => resource,
    }
}

/// The reader of the provider, which [`gather`] collects through too.
#[derive(Debug)]
struct SharedReader(Arc<ManualReader>);

impl MetricReader for SharedReader {
    fn register_pipeline(&self, pipeline: Weak<Pipeline>) {
        self.0.register_pipeline(pipeline);
    }

    fn collect(&self, metrics: &mut ResourceMetrics) -> OTelSdkResult {
        self.0.collect(metrics)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }

    fn temporality(&self, kind: InstrumentKind) -> Temporality {
        self.0.temporality(kind)
    }
}

/// A family of the text format: the series of a metric, under one name.
struct Family {
    help: String,
    kind: &'static str,
    series: Vec<Series>,
}

/// A series, with its labels sorted by name, and its samples: a suffix of the
/// name, the `le` label of a bucket, and the value.
struct Series {
    labels: Vec<(String, String)>,
    samples: Vec<(&'static str, Option<String>, f64)>,
}

/// The text format of `metrics`, as Go's Prometheus exporter and promhttp
/// give it: the names with their unit and `_total`, the labels of the scope,
/// `target_info`, and the families and their series sorted.
fn encode(metrics: &ResourceMetrics) -> String {
    let mut families = BTreeMap::<String, Family>::new();
    for scope in metrics.scope_metrics() {
        let scope_labels = [
            (
                "otel_scope_name".to_owned(),
                scope.scope().name().to_owned(),
            ),
            (
                "otel_scope_schema_url".to_owned(),
                scope.scope().schema_url().unwrap_or("").to_owned(),
            ),
            (
                "otel_scope_version".to_owned(),
                scope.scope().version().unwrap_or("").to_owned(),
            ),
        ];
        for metric in scope.metrics() {
            add_metric(&mut families, metric, &scope_labels);
        }
    }
    let target = Series {
        labels: labels(metrics.resource().iter(), &[]),
        samples: vec![("", None, 1.0)],
    };
    families.insert(
        "target_info".to_owned(),
        Family {
            help: "Target metadata".to_owned(),
            kind: "gauge",
            series: vec![target],
        },
    );
    let mut text = String::new();
    for (name, family) in &mut families {
        family
            .series
            .sort_by(|a, b| compare_labels(&a.labels, &b.labels));
        let _ = writeln!(text, "# HELP {name} {}", escape_help(&family.help));
        let _ = writeln!(text, "# TYPE {name} {}", family.kind);
        for series in &family.series {
            for (suffix, le, value) in &series.samples {
                text.push_str(name);
                text.push_str(suffix);
                write_labels(&mut text, &series.labels, le.as_deref());
                text.push(' ');
                text.push_str(&format_float(*value));
                text.push('\n');
            }
        }
    }
    text
}

fn add_metric(
    families: &mut BTreeMap<String, Family>,
    metric: &Metric,
    scope_labels: &[(String, String)],
) {
    let (kind, series) = match metric.data() {
        AggregatedMetrics::F64(data) => data_series(data, scope_labels, |v| v),
        AggregatedMetrics::U64(data) => data_series(data, scope_labels, |v| v as f64),
        AggregatedMetrics::I64(data) => data_series(data, scope_labels, |v| v as f64),
    };
    let Some(kind) = kind else { return };
    let gauge = matches!(
        metric.data(),
        AggregatedMetrics::F64(MetricData::Gauge(_))
            | AggregatedMetrics::U64(MetricData::Gauge(_))
            | AggregatedMetrics::I64(MetricData::Gauge(_))
    );
    let name = name_of(metric.name(), metric.unit(), kind, gauge);
    let family = families.entry(name).or_insert_with(|| Family {
        help: metric.description().to_owned(),
        kind,
        series: Vec::new(),
    });
    family.series.extend(series);
}

/// The kind of the family of `data`, and its series. None for an exponential
/// histogram, which Oxia doesn't record.
fn data_series<T: Copy>(
    data: &MetricData<T>,
    scope_labels: &[(String, String)],
    to_f64: impl Fn(T) -> f64,
) -> (Option<&'static str>, Vec<Series>) {
    match data {
        MetricData::Gauge(gauge) => (Some("gauge"), gauge_series(gauge, scope_labels, to_f64)),
        MetricData::Sum(sum) => {
            let kind = if sum.is_monotonic() {
                "counter"
            } else {
                "gauge"
            };
            (Some(kind), sum_series(sum, scope_labels, to_f64))
        }
        MetricData::Histogram(histogram) => (
            Some("histogram"),
            histogram_series(histogram, scope_labels, to_f64),
        ),
        MetricData::ExponentialHistogram(_) => (None, Vec::new()),
    }
}

fn gauge_series<T: Copy>(
    gauge: &Gauge<T>,
    scope_labels: &[(String, String)],
    to_f64: impl Fn(T) -> f64,
) -> Vec<Series> {
    gauge
        .data_points()
        .map(|point| Series {
            labels: labels(attributes(point.attributes()), scope_labels),
            samples: vec![("", None, to_f64(point.value()))],
        })
        .collect()
}

fn sum_series<T: Copy>(
    sum: &Sum<T>,
    scope_labels: &[(String, String)],
    to_f64: impl Fn(T) -> f64,
) -> Vec<Series> {
    sum.data_points()
        .map(|point| Series {
            labels: labels(attributes(point.attributes()), scope_labels),
            samples: vec![("", None, to_f64(point.value()))],
        })
        .collect()
}

fn histogram_series<T: Copy>(
    histogram: &Histogram<T>,
    scope_labels: &[(String, String)],
    to_f64: impl Fn(T) -> f64,
) -> Vec<Series> {
    histogram
        .data_points()
        .map(|point| {
            let mut samples = Vec::new();
            let mut cumulative = 0;
            let mut counts = point.bucket_counts();
            for bound in point.bounds() {
                cumulative += counts.next().unwrap_or(0);
                samples.push(("_bucket", Some(format_float(bound)), cumulative as f64));
            }
            samples.push(("_bucket", Some("+Inf".to_owned()), point.count() as f64));
            samples.push(("_sum", None, to_f64(point.sum())));
            samples.push(("_count", None, point.count() as f64));
            Series {
                labels: labels(attributes(point.attributes()), scope_labels),
                samples,
            }
        })
        .collect()
}

fn attributes<'a>(
    attributes: impl Iterator<Item = &'a KeyValue>,
) -> impl Iterator<Item = (&'a Key, &'a Value)> {
    attributes.map(|attribute| (&attribute.key, &attribute.value))
}

/// The labels of a series, sorted by name: its attributes, and those of its
/// scope.
fn labels<'a>(
    attributes: impl Iterator<Item = (&'a Key, &'a Value)>,
    scope_labels: &[(String, String)],
) -> Vec<(String, String)> {
    let mut labels: Vec<_> = attributes
        .map(|(key, value)| (sanitize_label(key.as_str()), value.as_str().into_owned()))
        .chain(scope_labels.iter().cloned())
        .collect();
    labels.sort();
    labels
}

/// Orders the series of a family by the values of their labels, as
/// client_golang does.
fn compare_labels(a: &[(String, String)], b: &[(String, String)]) -> Ordering {
    for ((_, a), (_, b)) in a.iter().zip(b) {
        match a.cmp(b) {
            Ordering::Equal => {}
            unequal => return unequal,
        }
    }
    a.len().cmp(&b.len())
}

fn write_labels(text: &mut String, labels: &[(String, String)], le: Option<&str>) {
    if labels.is_empty() && le.is_none() {
        return;
    }
    text.push('{');
    let le = le.map(|le| ("le", le));
    let pairs = labels
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .chain(le);
    for (i, (name, value)) in pairs.enumerate() {
        if i > 0 {
            text.push(',');
        }
        text.push_str(name);
        text.push_str("=\"");
        for c in value.chars() {
            match c {
                '\\' => text.push_str("\\\\"),
                '"' => text.push_str("\\\""),
                '\n' => text.push_str("\\n"),
                c => text.push(c),
            }
        }
        text.push('"');
    }
    text.push('}');
}

fn escape_help(help: &str) -> String {
    help.replace('\\', "\\\\").replace('\n', "\\n")
}

/// The name of a metric in Prometheus, as Go's exporter gives it: valid, with
/// its unit, unless it ends with it already, and `_total` for a counter. The
/// unit `1` of a `gauge`, and not of an up-down counter, is `_ratio`.
fn name_of(name: &str, unit: &str, kind: &str, gauge: bool) -> String {
    let mut name = sanitize_name(name);
    let suffix = unit_suffix(unit, gauge);
    if !suffix.is_empty() && !name.ends_with(&format!("_{suffix}")) {
        name.push('_');
        name.push_str(&suffix);
    }
    if kind == "counter" && !name.ends_with("_total") {
        name.push_str("_total");
    }
    name
}

/// The suffix of `unit`: a word for the units of UCUM that the exporter knows,
/// the unit itself for another one, and nothing for an annotation, `{...}`.
fn unit_suffix(unit: &str, gauge: bool) -> String {
    let unit = match unit.find('{') {
        Some(at) => &unit[..at],
        None => unit,
    };
    if unit == "1" {
        return if gauge {
            "ratio".to_owned()
        } else {
            String::new()
        };
    }
    let (main, per) = match unit.split_once('/') {
        Some((main, per)) => (main, Some(per)),
        None => (unit, None),
    };
    let mut suffix = sanitize_unit(unit_word(main));
    if let Some(per) = per {
        let per = sanitize_unit(per_unit_word(per));
        if !per.is_empty() {
            if suffix.is_empty() {
                suffix = format!("per_{per}");
            } else {
                suffix = format!("{suffix}_per_{per}");
            }
        }
    }
    suffix
}

fn unit_word(unit: &str) -> &str {
    match unit {
        "d" => "days",
        "h" => "hours",
        "min" => "minutes",
        "s" => "seconds",
        "ms" => "milliseconds",
        "us" => "microseconds",
        "ns" => "nanoseconds",
        "By" => "bytes",
        "KiBy" => "kibibytes",
        "MiBy" => "mebibytes",
        "GiBy" => "gibibytes",
        "TiBy" => "tibibytes",
        "KBy" => "kilobytes",
        "MBy" => "megabytes",
        "GBy" => "gigabytes",
        "TBy" => "terabytes",
        "m" => "meters",
        "V" => "volts",
        "A" => "amperes",
        "J" => "joules",
        "W" => "watts",
        "g" => "grams",
        "Cel" => "celsius",
        "Hz" => "hertz",
        "%" => "percent",
        unit => unit,
    }
}

fn per_unit_word(unit: &str) -> &str {
    match unit {
        "s" => "second",
        "m" => "minute",
        "h" => "hour",
        "d" => "day",
        "w" => "week",
        "mo" => "month",
        "y" => "year",
        unit => unit,
    }
}

fn sanitize_unit(unit: &str) -> String {
    let unit: String = unit
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    unit.trim_matches('_').to_owned()
}

fn sanitize_name(name: &str) -> String {
    let mut sanitized: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == ':' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.starts_with(|c: char| c.is_ascii_digit()) {
        sanitized.insert(0, '_');
    }
    sanitized
}

fn sanitize_label(name: &str) -> String {
    let mut sanitized: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.starts_with(|c: char| c.is_ascii_digit()) {
        sanitized.insert_str(0, "key_");
    }
    sanitized
}

/// `value` as Go's `strconv.FormatFloat(value, 'g', -1, 64)` gives it, as
/// client_golang writes the values: the shortest digits, with an exponent when
/// it is below -4 or at least 6, as `1e+06`.
fn format_float(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_owned();
    }
    if value.is_infinite() {
        return if value > 0.0 { "+Inf" } else { "-Inf" }.to_owned();
    }
    if value == 0.0 {
        return "0".to_owned();
    }
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("checked: a finite float has an exponent");
    let exponent: i32 = exponent.parse().expect("checked: an exponent is a number");
    if !(-4..6).contains(&exponent) {
        let sign = if exponent < 0 { '-' } else { '+' };
        return format!("{mantissa}e{sign}{:02}", exponent.abs());
    }
    format!("{value}")
}

#[cfg(test)]
mod tests;
