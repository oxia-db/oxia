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

use oxia_async::promise;

use super::*;

/// A promise that nobody keeps is the one of a write that was dropped before it was applied.
#[compio::test]
async fn test_promise_fails_once_nobody_has_the_write() {
    let (resolver, committed) = promise();
    drop(resolver);
    let error = Promise::new(7, committed).response().await.unwrap_err();
    assert!(
        matches!(error, ShardError::EntryNotApplied { offset: 7 }),
        "{error}"
    );
}

/// A client gets the response alone of what the write did.
#[compio::test]
async fn a_promise_gives_a_client_the_response() {
    let (resolver, committed) = promise();
    let response = WriteResponse::default();
    let applied = Committed {
        offset: 7,
        response: response.clone(),
    };
    resolver.resolve(Ok(applied));
    let answered = Promise::new(7, committed).response().await;
    assert_eq!(answered.unwrap(), response);
}
