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

use std::path::Path;

use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::kvstore::{Factory, FactoryOptions, StoreEnv};
use oxia_db::{Db, TermOptions};
use oxia_proto::replication::KeySortingType;
use oxia_rt::Runtime;
use roble::FileFs;

use super::fixtures::{are_free, run};
use crate::option::Options;
use crate::router::service::tests::{answer, start};
use crate::server::tests::fixtures::{DataDir, HEALTH_CHECK, connect, options, ports};
use crate::slots::{Server, SlotError, StandaloneShards, StartError};

const SHARDS: StandaloneShards = StandaloneShards {
    count: 4,
    key_sorting: KeySortingType::NATURAL,
    notifications_enabled: false,
};

/// The shards lead in a new term once the server has started, on every slot,
/// and the public port says that it is ready. The server has no internal port
/// and no `MANIFEST`.
#[test]
fn test_server_start_standalone_leads_the_shards() {
    let _ports = ports();
    let dir = DataDir::new("slots-standalone");
    run(async |runtime| {
        for _ in 0..2 {
            let server = Server::start_standalone(options(3, &dir), SHARDS).await;
            let server = server.unwrap();
            assert_eq!(server.internal_port(), 0);
            let client = connect(&runtime, server.public_port()).await;
            let readiness = b"\x0a\x0eoxia-readiness";
            let (ready, _send) = start(&client, HEALTH_CHECK, &[], &[readiness]).await;
            assert_eq!(answer(ready).await.1.0, "0");
            server.close().await.unwrap();
        }
        assert!(!dir.0.join("MANIFEST").exists());
        for shard in 0..4 {
            with_db(&runtime, &dir.0, shard, async |db| {
                let (term, options) = db.read_term().await.unwrap();
                assert_eq!(term, 1);
                assert!(!options.notifications_enabled);
            })
            .await;
        }
    });
}

/// A shard that refuses to lead, here at the last term, fails the start, which
/// closes the shards that lead: the next start opens them again.
#[test]
fn test_server_start_standalone_fails_when_a_shard_does_not_lead() {
    let _ports = ports();
    let dir = DataDir::new("slots-standalone-lead");
    run(async |runtime| {
        with_db(&runtime, &dir.0, 1, async |db| {
            let options = TermOptions::default();
            db.update_term(i64::MAX, &options, 0).await.unwrap();
        })
        .await;
        let mut options = options(2, &dir);
        let started = Server::start_standalone(options.clone(), SHARDS).await;
        let error = started.unwrap_err();
        let StartError::Lead(error) = error else {
            panic!("{error}")
        };
        assert_eq!(error.shard, 1);

        let shards = StandaloneShards { count: 1, ..SHARDS };
        let server = Server::start_standalone(options.clone(), shards).await;
        let server = server.unwrap();
        let port = server.public_port();
        server.close().await.unwrap();

        // One that fails once the shards lead
        options.server.public.bind_address = format!("127.0.0.1:{port}");
        let failing = invalid_authentication(options.clone());
        let started = Server::start_standalone(failing, shards).await;
        let error = started.unwrap_err();
        assert!(
            matches!(error, StartError::Slot(SlotError::Failed(_))),
            "{error}"
        );
        assert!(are_free([port, port]));
        let server = Server::start_standalone(options, shards).await;
        server.unwrap().close().await.unwrap();
    });
}

fn invalid_authentication(mut options: Options) -> Options {
    options.server.public.auth.provider = "ldap".to_owned();
    options
}

/// Runs `with` on the database of `shard` in `dir`, which no server has open.
async fn with_db(runtime: &Runtime, dir: &Path, shard: i64, with: impl AsyncFnOnce(&Db<FileFs>)) {
    let options = FactoryOptions {
        data_dir: dir.to_owned(),
        cache_size_mb: 1,
        use_wal: false,
        sync_data: false,
    };
    let factory = Factory::new(StoreEnv::new(FileFs, runtime.clone()), options);
    let db = Db::open(&factory, DEFAULT_NAMESPACE, shard, None).await;
    let db = db.unwrap();
    with(&db).await;
    db.close().await.unwrap();
}
