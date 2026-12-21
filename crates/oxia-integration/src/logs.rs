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

use std::cell::RefCell;
use std::fmt::Debug;
use std::rc::{Rc, Weak};
use std::sync::Once;

use compio_sim::machine::{self, Machine};
use tracing::field::{Field, Visit};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

#[cfg(test)]
#[path = "test/logs.rs"]
mod tests;

/// An event that a server of a [`Cluster`](crate::Cluster) logged, with its
/// fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEvent {
    /// The index of the server in its cluster.
    pub server: usize,
    /// Its level.
    pub level: Level,
    /// Its module, e.g. `oxia_dataserver::internal_rpc_server`.
    pub target: String,
    /// Its message.
    pub message: String,
    /// Its other fields, in the order the event gives them, each as it
    /// displays (`%`), or as it debugs (`?`) where the event says so.
    pub fields: Vec<(String, String)>,
}

impl LogEvent {
    /// The value of the field `name`.
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value.as_str())
    }

    /// The namespace of the event, if it names one.
    #[must_use]
    pub fn namespace(&self) -> Option<&str> {
        self.field("namespace")
    }

    /// The shard of the event, if it names one.
    #[must_use]
    pub fn shard(&self) -> Option<i64> {
        self.field("shard")?.parse().ok()
    }
}

/// What a cluster collects: the events of its machines' processes.
#[derive(Debug)]
pub(crate) struct Sink {
    machines: Vec<Machine>,
    events: RefCell<Vec<LogEvent>>,
}

thread_local! {
    /// The sinks of the clusters of the simulation that runs on this thread:
    /// a simulation runs on one thread, so the simulations of the other tests
    /// of the process, on theirs, never log into them.
    static SINKS: RefCell<Vec<Weak<Sink>>> = const { RefCell::new(Vec::new()) };
}

/// The events of Oxia's crates, all levels, that the processes of a cluster's
/// machines log.
struct Capture;

impl Sink {
    /// Collects, from now on, what the processes on `machines` log; machine
    /// `i` is server `i`.
    pub(crate) fn new(machines: Vec<Machine>) -> Rc<Sink> {
        install();
        let sink = Rc::new(Sink {
            machines,
            events: RefCell::default(),
        });
        SINKS.with_borrow_mut(|sinks| {
            sinks.retain(|sink| sink.strong_count() > 0);
            sinks.push(Rc::downgrade(&sink));
        });
        sink
    }

    pub(crate) fn events(&self) -> Vec<LogEvent> {
        self.events.borrow().clone()
    }
}

/// Installs the process-wide subscriber that the clusters collect their
/// servers' logs through, once: a server's cores log on runtimes of their
/// own, which a subscriber of the test's thread (`with_default`) doesn't
/// reach. A process that set another fails here.
pub(crate) fn install() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let subscriber = tracing_subscriber::registry().with(Capture);
        tracing::subscriber::set_global_default(subscriber)
            .expect("the clusters' subscriber is the process's");
    });
}

fn is_oxia(metadata: &Metadata<'_>) -> bool {
    metadata.target().starts_with("oxia")
}

impl<S: Subscriber> Layer<S> for Capture {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if is_oxia(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, S>) -> bool {
        is_oxia(metadata)
    }

    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let _ = SINKS.try_with(|sinks| {
            let Ok(sinks) = sinks.try_borrow() else {
                return;
            };
            if sinks.is_empty() || !compio_sim::is_simulation() {
                return;
            }
            let Some(machine) = machine::current() else {
                return;
            };
            for sink in sinks.iter().filter_map(Weak::upgrade) {
                if let Some(server) = sink.machines.iter().position(|m| *m == machine) {
                    let recorded = record(event, server);
                    sink.events.borrow_mut().push(recorded);
                }
            }
        });
    }
}

fn record(event: &Event<'_>, server: usize) -> LogEvent {
    let metadata = event.metadata();
    let mut fields = Fields::default();
    event.record(&mut fields);
    LogEvent {
        server,
        level: *metadata.level(),
        target: metadata.target().to_owned(),
        message: fields.message,
        fields: fields.fields,
    }
}

#[derive(Default)]
struct Fields {
    message: String,
    fields: Vec<(String, String)>,
}

impl Fields {
    fn push(&mut self, field: &Field, value: String) {
        if field.name() == "message" {
            self.message = value;
        } else {
            self.fields.push((field.name().to_owned(), value));
        }
    }
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.push(field, value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.push(field, format!("{value:?}"));
    }
}
