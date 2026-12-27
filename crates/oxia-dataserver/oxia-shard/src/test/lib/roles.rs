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

//! The tests of the calls that open a shard and move it from one role to the next, and of
//! those that it serves in each.

use oxia_db::tests::CapturedLogs;

use crate::director::tests::{INVALID_NAMESPACE, NAMESPACE, simulate};
use crate::error::ShardError;
use crate::{Role, ShardControl, ShardDirector};

/// A new term without a number is the one after the shard's, for a server without a coordinator: also
/// the first one, which opens it, those of calls that wait for each other, and none after the last.
#[compio::test]
async fn a_new_term_without_a_number_is_the_next_one() {
    simulate(async |env| {
        let sd = env.shard(1);
        let next = async || sd.new_term(None, None).await;
        assert_eq!(next().await.unwrap().term, 0);
        let (first, second) = tokio::join!(next(), next());
        assert_eq!((first.unwrap().term, second.unwrap().term), (1, 2));

        let last = sd.new_term(Some(i64::MAX), None).await;
        assert_eq!(last.unwrap().term, i64::MAX);
        let err = next().await.unwrap_err();
        assert!(
            matches!(err, ShardError::TermInvalid { current, .. } if current == i64::MAX),
            "{err}"
        );
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Fenced, i64::MAX)
        );
        sd.close().await;
    })
    .await;
}

/// A namespace that can't name a directory makes no shard: it would keep it, and never open its files.
/// The next call makes the shard, in its own.
#[compio::test]
async fn test_shards_director_open_with_an_invalid_namespace() {
    simulate(async |env| {
        let director = &env.director;
        let err = director.get_or_create(1, INVALID_NAMESPACE).unwrap_err();
        assert!(matches!(err, ShardError::NamespaceInvalid(_)), "{err}");
        assert!(err.to_string().contains("invalid path"), "{err}");
        let err = director.get(1, None).unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");

        let sd = director.get_or_create(1, NAMESPACE).unwrap();
        sd.new_term(Some(1), None).await.unwrap();
        sd.close().await;
    })
    .await;
}

#[compio::test]
async fn test_shards_director_debug() {
    simulate(async |env| {
        let sd = env.shard(1);
        let director = format!("{:?}", env.director);
        assert!(director.contains("Shard { id: 1, .. }"), "{director}");
        sd.close().await;
    })
    .await;
}

/// A shard stays in the namespace of the call that made it. A call that names another one is logged,
/// and gets the shard, even if that has its files open again after a failure.
#[compio::test]
async fn it_keeps_its_first_namespace() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    simulate(async |env| {
        let director = &env.director;
        let sd = director.get_or_create(1, NAMESPACE).unwrap();
        sd.new_term(Some(1), None).await.unwrap();
        env.fs.fail_at(1);
        sd.delete(1).await.unwrap_err();
        env.fs.stop_failing();
        for (called, term) in [("other", 2), (INVALID_NAMESPACE, 3)] {
            let same = director.get_or_create(1, called).unwrap();
            assert!(same.is_same(&sd));
            same.new_term(Some(term), None).await.unwrap();
        }
        assert!(!env.wal_dir.0.join("other").exists());
        sd.close().await;
    })
    .await;
    let logged = logs.lines("names another namespace");
    let named = format!("namespace=\"{NAMESPACE}\" shard=1 called=\"");
    assert_eq!(logged.len(), 2, "{logged:?}");
    assert!(
        logged.iter().all(|line| line.contains(&named)),
        "{logged:?}"
    );
}
