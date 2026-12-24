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

use crate::controller::lead::leader_controller::log::{DbFlush, log_state};
use crate::controller::lead::leader_controller::tests::{
    NAMESPACE, for_each_failing_op, simulate, write,
};
use crate::error::LeaderError;
use crate::wal::FlushDatabase;
use oxia_db::TermOptions;
use std::rc::Rc;

/// The leader flushes its database before the log trims, while it has one.
#[test]
fn test_db_flush() {
    simulate(async |env| {
        let db = Rc::new(env.open_db().await);
        let flush = DbFlush(Rc::downgrade(&db));
        flush.flush_database().await.unwrap();
        Rc::into_inner(db).unwrap().close().await.unwrap();
        flush.clone().flush_database().await.unwrap();
    });
}

#[test]
fn test_get_log_state_fails_when_the_commit_offset_cant_be_read() {
    let mut db_errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            lc.close().await.unwrap();
            let db = env.cold().open_db().await;
            db.update_term(2, &TermOptions::default(), 0).await.unwrap();
            let wal = env.open_wal(NAMESPACE).await;

            let (state, failed) = env
                .failing_at(n, async || {
                    log_state::<_, LeaderError>(Some(&wal), &db).await
                })
                .await;
            match state {
                Ok((head, commit_offset)) => assert_eq!((head.offset, commit_offset), (0, 0)),
                Err(LeaderError::Db(_)) => db_errors += 1,
                Err(err) => panic!("{err}"),
            }
            wal.close().await.unwrap();
            db.close().await.unwrap();
            failed
        })
    });
    assert!(db_errors > 0);
}
