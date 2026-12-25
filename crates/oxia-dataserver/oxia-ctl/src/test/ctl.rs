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

//! What the ctl does with each message, and what it tells the data slots, which here only
//! note it.

use std::path::Path;

use oxia_db::tests::Logs;
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_proto::replication::KeySortingType;
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::error::{LeadError, ManifestError};

const INSTANCE: &str = "cluster-a";

/// The ctl of two data slots, and what it told them: the slot, and the message.
struct Env {
    ctl: Ctl<SimFs>,
    told: RefCell<Vec<(usize, ToData)>>,
}

impl Env {
    /// The ctl of a server bound to `instance_id`, or that no handshake has bound.
    async fn bound(instance_id: Option<&str>) -> Self {
        let manifest = Manifest::open(SimFs::new(), Path::new("db")).await.unwrap();
        if let Some(instance_id) = instance_id {
            manifest.set_instance_id(instance_id).await.unwrap();
        }
        Env::new(Some(manifest))
    }

    fn new(manifest: Option<Manifest<SimFs>>) -> Self {
        Env {
            ctl: Ctl::new(2, manifest),
            told: RefCell::default(),
        }
    }

    async fn handle(&self, message: ToCtl) {
        let mail =
            async |slot: SlotId, message| self.told.borrow_mut().push((slot.index(), message));
        self.ctl.handle(message, mail).await;
    }

    /// The answer to the message that `message` makes.
    async fn ask<T>(&self, message: impl FnOnce(oneshot::Sender<T>) -> ToCtl) -> T {
        let (reply, answer) = oneshot::channel();
        self.handle(message(reply)).await;
        answer.await.unwrap()
    }

    /// Where `shard` is, for a call that opens it, of the instance `instance_id`.
    async fn open(&self, shard: i64, instance_id: Option<&str>) -> Found {
        let instance_id = instance_id.map(str::to_owned);
        self.ask(|reply| ToCtl::Find {
            shard,
            may_open: true,
            instance_id,
            reply,
        })
        .await
    }

    async fn assign(&self) -> Result<(), ProtocolError> {
        let message = ShardAssignments {
            allowed_authorities: vec![b"oxia:6648".to_vec()],
            ..ShardAssignments::default()
        };
        let assignments = Box::new(message.into());
        self.ask(|reply| ToCtl::Assign { assignments, reply }).await
    }

    async fn bind(&self, instance_id: &str) -> Result<Bound, ProtocolError> {
        let instance_id = instance_id.to_owned();
        self.ask(|reply| ToCtl::Bind { instance_id, reply }).await
    }
}

fn run(test: impl AsyncFnOnce()) {
    Runtime::block_on_compio(async |_| test().await).unwrap();
}

fn on_slot(slot: u32) -> Found {
    Found::Slot {
        slot: SlotId::new(slot),
        instance_id: Some(INSTANCE.to_owned()),
    }
}

/// A new shard goes to the slot with the fewest, and leaves it once it is deleted, which every
/// data slot hears.
#[test]
fn test_ctl_find_and_left() {
    run(async || {
        let env = Env::bound(Some(INSTANCE)).await;
        for (shard, slot) in [(1, 0), (2, 1), (3, 0), (1, 0)] {
            assert_eq!(env.open(shard, Some(INSTANCE)).await, on_slot(slot));
        }
        // Not for another instance
        let nowhere = Found::None {
            instance_id: Some(INSTANCE.to_owned()),
        };
        assert_eq!(env.open(4, Some("cluster-b")).await, nowhere);

        env.handle(ToCtl::Left { shard: 2 }).await;
        let told = env.told.take();
        let told: Vec<_> = told
            .iter()
            .map(|(slot, message)| (*slot, message))
            .collect();
        assert!(matches!(
            told[..],
            [
                (0, ToData::Left { shard: 2 }),
                (1, ToData::Left { shard: 2 })
            ]
        ));
        assert_eq!(env.open(4, Some(INSTANCE)).await, on_slot(1));
    });
}

/// A handshake binds the server once. Nothing is placed before.
#[test]
fn test_ctl_bind() {
    run(async || {
        let env = Env::bound(None).await;
        assert_eq!(env.open(1, Some(INSTANCE)).await, Found::NotInitialized);
        assert!(env.bind(INSTANCE).await.unwrap().unwrap());
        assert!(!env.bind(INSTANCE).await.unwrap().unwrap());
        let refused = env.bind("cluster-b").await.unwrap().unwrap_err();
        assert!(matches!(refused, ManifestError::OtherInstanceId { .. }));
        assert_eq!(env.open(1, Some(INSTANCE)).await, on_slot(0));
    });
}

/// Each data slot leads its part of the shards of a standalone server, and only then do they
/// get the assignments. The first failure ends the start.
#[test]
fn test_ctl_lead_standalone() {
    run(async || {
        for failing in [None, Some(1)] {
            let env = Env::new(None);
            let mail = async |slot: SlotId, message| match message {
                ToData::Lead { shards, reply, .. } => {
                    let error = |shard| LeadError {
                        shard,
                        source: Status::aborted("x"),
                    };
                    let failed = failing.filter(|shard| shards.contains(shard));
                    reply
                        .send(failed.map_or(Ok(()), |shard| Err(error(shard))))
                        .unwrap();
                    env.told
                        .borrow_mut()
                        .push((slot.index(), ToData::Left { shard: shards[0] }));
                }
                message => env.told.borrow_mut().push((slot.index(), message)),
            };
            let (reply, led) = oneshot::channel();
            let shards = StandaloneShards {
                count: 3,
                key_sorting: KeySortingType::NATURAL,
                notifications_enabled: true,
            };
            env.ctl.handle(ToCtl::Lead { shards, reply }, mail).await;
            let led = led.await.unwrap();
            let assigned = env.told.take().split_off(2);
            match failing {
                None => {
                    led.unwrap();
                    assert!(matches!(
                        assigned[..],
                        [(0, ToData::Assignments(_)), (1, ToData::Assignments(_))]
                    ));
                }
                Some(shard) => {
                    let error = led.unwrap_err().to_string();
                    assert!(error.starts_with(&format!("failed to lead shard {shard}: ")));
                    assert!(assigned.is_empty());
                }
            }
        }
    });
}

/// A ctl that closes answers, but places no shard and changes nothing.
#[test]
fn test_ctl_close() {
    run(async || {
        let env = Env::bound(Some(INSTANCE)).await;
        assert_eq!(env.open(1, Some(INSTANCE)).await, on_slot(0));
        env.ctl.close();
        assert_eq!(env.open(1, Some(INSTANCE)).await, on_slot(0));
        let none = Found::None {
            instance_id: Some(INSTANCE.to_owned()),
        };
        assert_eq!(env.open(2, Some(INSTANCE)).await, none);
        let refused = env.assign().await;
        assert_eq!(refused, Err(ProtocolError::ResourceUnavailable));
        assert!(env.told.borrow().is_empty());
        let refused = env.bind(INSTANCE).await.unwrap_err();
        assert_eq!(refused, ProtocolError::ResourceUnavailable);
        let debug = format!("{:?}", env.ctl);
        assert!(
            debug.starts_with("Ctl { closing: true, routes: "),
            "{debug}"
        );

        // A data slot must not take this server for a standalone one
        let env = Env::bound(None).await;
        env.ctl.close();
        assert_eq!(env.open(1, None).await, Found::NotInitialized);
    });
}

/// As Go, which logs the assignments only at the debug level.
#[test]
fn test_ctl_assign_logs() {
    run(async || {
        let env = Env::bound(Some(INSTANCE)).await;
        // With a second subscriber, each log asks the subscriber of its thread
        let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        for (level, expected) in [
            (tracing::Level::INFO, " INFO Update shard assignments."),
            (
                tracing::Level::DEBUG,
                "DEBUG Update shard assignments. assignments=Assignments { leaders: {}, \
                 allowed_authorities: {\"oxia:6648\"}, .. }",
            ),
        ] {
            let logs = Logs::default();
            let writer = logs.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(level)
                .with_target(false)
                .without_time()
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            let _logged = tracing::subscriber::set_default(subscriber);
            env.assign().await.unwrap();
            assert_eq!(env.told.take().len(), 2);
            let text = logs.text();
            assert!(text.lines().any(|line| line == expected), "{text}");
        }
    });
}
