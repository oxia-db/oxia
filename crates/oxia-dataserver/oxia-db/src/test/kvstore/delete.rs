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

use oxia_key::compare::Encoder;

use crate::kvstore::Comparison::Equal;
use crate::kvstore::tests::{DirFs, get, new_kv, put_all, simulate_on};

/// Wherever the removal of a store stops, as its process dies or its machine crashes, the store is whole or gone, and
/// can be removed again.
#[compio::test]
async fn test_kv_delete_can_stop_anywhere() {
    for is_crash in [false, true] {
        let mut gone = Vec::new();
        for n in 1.. {
            let is_done = simulate_on(DirFs::default(), async |factory, fs| {
                let kv = new_kv(&factory, Encoder::Natural).await;
                put_all(&kv, &[b"a"]).await;
                kv.flush().await.unwrap();
                let deleted = fs.stop_at(n, kv.delete()).await;
                if is_crash {
                    fs.crash();
                }

                let kv = new_kv(&factory, Encoder::Natural).await;
                gone.push(get(&kv, b"a", Equal).await.is_none());
                kv.delete().await.unwrap();
                deleted.map(Result::unwrap).is_some()
            });
            if is_done.await {
                break;
            }
        }
        assert!(gone.is_sorted(), "{gone:?}");
        assert_eq!((gone[0], gone.last()), (false, Some(&true)));
    }
}
