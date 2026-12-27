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
use crate::state::leader::tests::simulate;

/// A promise that nobody keeps is the one of a write that got no entry.
#[compio::test]
async fn test_promise_fails_once_nobody_has_the_write() {
    simulate(async |_| {
        let (resolver, committed) = promise();
        drop(resolver);
        let error = Promise::new(committed).response().await.unwrap_err();
        let role = Role::Leader;
        assert_eq!(
            error.to_string(),
            ShardError::NotLeader { role }.to_string()
        );
    })
    .await;
}
