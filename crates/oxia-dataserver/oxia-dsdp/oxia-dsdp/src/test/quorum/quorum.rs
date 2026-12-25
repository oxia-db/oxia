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

use super::*;
use crate::shard::leader::tests::simulate;
use oxia_db::tests::{put, puts};

/// The log drops the entries in flight after the one that fails, and takes the next one at
/// the same offset: only the first says why.
#[test]
fn the_entries_after_one_that_fails_are_rewound() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let quorum = lc.quorum();
        let fail = |offset| {
            // The log refuses any entry but the next one
            let append = quorum.storage().log.append(1000, b"entry");
            let (resolver, applied) = promise();
            let answer = Answer {
                offset,
                proposed_at: env.runtime.now(),
                resolver,
            };
            let _ = quorum.appended.send(Appended::Entry { append, answer });
            applied
        };
        for round in 0..2 {
            let failed = [fail(0), fail(1), fail(2)];
            for (offset, failed) in failed.into_iter().enumerate() {
                let error = failed.await.unwrap().unwrap_err();
                let rewound = matches!(error, ShardError::Rewound);
                assert_eq!(rewound, offset > 0, "{round}: {error}");
            }
        }
        lc.write(puts(vec![put("a", "v")])).await.unwrap();
        drop(quorum);
        lc.close().await.unwrap();
    });
}
