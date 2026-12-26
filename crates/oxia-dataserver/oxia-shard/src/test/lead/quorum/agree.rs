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

//! The tests of what the logs of two members have in common.

use std::path::PathBuf;

use oxia_rt::Runtime;

use super::*;
use crate::replica::storage::tests::{append_all, entry, run};
use crate::replica::storage::{entry_id, open_in};

/// The highest entry of a term is found by a binary search on the terms,
/// which never go down.
#[test]
fn test_highest_entry_of_term() {
    run("terms", async |runtime: Runtime, dir: PathBuf| {
        let storage = open_in(runtime, &dir, 0).await;
        let of_none = highest_entry_of_term(&storage, 1).await.unwrap();
        assert_eq!(of_none, entry_id(INVALID_TERM, INVALID_OFFSET));

        let terms = [1, 1, 1, 3, 3, 4, 7, 7, 7, 7];
        let entries = terms.iter().zip(0..).map(|(&t, o)| entry(t, o, 10));
        append_all(&storage.log, entries).await;
        for (term, expected) in [
            (0, entry_id(INVALID_TERM, INVALID_OFFSET)),
            (1, entry_id(1, 2)),
            (2, entry_id(1, 2)),
            (3, entry_id(3, 4)),
            (4, entry_id(4, 5)),
            (6, entry_id(4, 5)),
            (7, entry_id(7, 9)),
            (8, entry_id(7, 9)),
        ] {
            let highest = highest_entry_of_term(&storage, term).await.unwrap();
            assert_eq!(highest, expected, "{term}");
        }
        storage.close().await.unwrap();
    });
}

/// An entry that isn't a `LogEntry` has no term.
#[test]
fn test_highest_entry_of_term_fails_on_an_undecodable_entry() {
    run(
        "undecodable-term",
        async |runtime: Runtime, dir: PathBuf| {
            let storage = open_in(runtime, &dir, 0).await;
            storage.log.append(0, &[0xff]).await.unwrap();
            let error = highest_entry_of_term(&storage, 1).await.unwrap_err();
            assert!(
                matches!(error, ShardError::InvalidEntry { offset: 0, .. }),
                "{error}"
            );
            storage.close().await.unwrap();
        },
    );
}
