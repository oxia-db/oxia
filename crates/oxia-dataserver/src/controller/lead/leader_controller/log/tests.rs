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

use crate::controller::lead::leader_controller::error::LeaderError;
use crate::controller::lead::leader_controller::log::{DbProvider, log_state};
use crate::controller::lead::leader_controller::tests::{
    NAMESPACE, NoProvider, SHARD, for_each_failing_op, simulate, write,
};
use crate::db::TermOptions;
use crate::wal::CommitOffsetProvider;
use std::cell::Cell;
use std::rc::Rc;

#[test]
fn test_db_provider() {
    simulate(async |env| {
        let db = Rc::new(env.open_db().await);
        let provider = DbProvider {
            db: Rc::downgrade(&db),
            applied_offset: Rc::new(Cell::new(7)),
        };
        assert_eq!(provider.commit_offset(), 7);
        provider.flush_database().await.unwrap();
        Rc::into_inner(db).unwrap().close().await.unwrap();
        provider.flush_database().await.unwrap();
    });
}

#[test]
fn test_get_log_state_fails_when_the_commit_offset_cant_be_read() {
    let (mut db_errors, mut wal_errors) = (0, 0);
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            lc.close().await.unwrap();
            let db = env.cold().open_db().await;
            db.update_term(2, &TermOptions::default(), 0).await.unwrap();
            let wal = env.wal.new_wal(NAMESPACE, SHARD, NoProvider).await.unwrap();

            let (state, failed) = env
                .failing_at(n, async || log_state::<_, LeaderError>(&wal, &db).await)
                .await;
            match state {
                Ok((head, commit_offset)) => assert_eq!((head.offset, commit_offset), (0, 0)),
                Err(LeaderError::Db(_)) => db_errors += 1,
                Err(LeaderError::Wal(_)) => wal_errors += 1,
                Err(err) => panic!("{err}"),
            }
            wal.close().await.unwrap();
            db.close().await.unwrap();
            failed
        })
    });
    assert!(db_errors > 0);
    assert!(wal_errors > 0);
}
