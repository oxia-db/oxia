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

use std::cell::Cell;

use compio_sim::process;
use tokio::sync::oneshot;

use super::*;

#[test]
fn test_sink_collects_the_events_of_its_machines() {
    crate::test(|_| async {
        let datacenter = machine::add_datacenter();
        let machines: Vec<_> = (0..3)
            .map(|i| machine::add(format!("server-{i}"), datacenter))
            .collect();
        let sink = Sink::new(machines[..2].to_vec());
        let other = Sink::new(machines[2..].to_vec());

        // Neither the test's own task nor another machine logs into it
        tracing::info!(shard = 1, "from the test");
        on(machines[2], || {
            tracing::info!(shard = 2, "from another machine")
        })
        .await;
        on(machines[1], || {
            let namespace = "default";
            tracing::warn!(%namespace, shard = 5, term = 7, name = "n", "from server {}", 1);
            tracing::debug!("a debug line");
            tracing::info!(target: "h2", "from another crate");
        })
        .await;

        let events = sink.events();
        assert_eq!(events.len(), 2, "{events:?}");
        let event = &events[0];
        assert_eq!(event.server, 1);
        assert_eq!(event.level, Level::WARN);
        assert_eq!(event.target, module_path!());
        assert_eq!(event.message, "from server 1");
        assert_eq!(event.namespace(), Some("default"));
        assert_eq!(event.shard(), Some(5));
        assert_eq!(event.field("term"), Some("7"));
        assert_eq!(event.field("name"), Some("n"));
        assert_eq!(event.field("missing"), None);
        assert_eq!(events[1].level, Level::DEBUG);
        assert_eq!(events[1].shard(), None);

        let others = other.events();
        assert_eq!(others.len(), 1, "{others:?}");
        assert_eq!((others[0].server, others[0].shard()), (0, Some(2)));
    });
}

#[test]
fn test_sink_dropped_collects_nothing() {
    crate::test(|_| async {
        let datacenter = machine::add_datacenter();
        let server = machine::add("server-0", datacenter);
        drop(Sink::new(vec![server]));
        let sink = Sink::new(vec![server]);
        on(server, || tracing::info!("once")).await;
        assert_eq!(sink.events().len(), 1);
        SINKS.with_borrow(|sinks| assert_eq!(sinks.len(), 1));
    });
}

/// Runs `log` in a process on `machine`, and waits for it.
async fn on(machine: Machine, log: impl Fn() + 'static) {
    let (done, logged) = oneshot::channel();
    let done = Cell::new(Some(done));
    let log = Rc::new(log);
    process::spawn_on(machine, "logger", move || {
        let (done, log) = (done.take(), Rc::clone(&log));
        async move {
            log();
            if let Some(done) = done {
                let _ = done.send(());
            }
        }
    });
    logged.await.unwrap();
}
