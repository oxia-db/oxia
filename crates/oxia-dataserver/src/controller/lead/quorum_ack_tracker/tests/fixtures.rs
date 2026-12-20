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

use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};

use crate::controller::lead::leader_controller::tests::{
    Env as LeaderEnv, Lc, become_leader, new_term,
};
use crate::db::tests::{WakeCounter, put, puts};

/// A waker that counts its wakes, and its count.
pub(super) fn counting_waker() -> (Arc<WakeCounter>, Waker) {
    let wakes = Arc::new(WakeCounter::default());
    (Arc::clone(&wakes), Waker::from(wakes))
}

pub(super) async fn cold_leader(env: &LeaderEnv) -> Rc<Lc> {
    let lc = env.open().await;
    new_term(&lc, 1).await.unwrap();
    become_leader(&lc, 1, 1, &[]).await.unwrap();
    lc.write(puts(vec![put("k", "0")])).await.unwrap();
    lc.flush_db().await;
    lc.close().await.unwrap();
    let lc = env.open_cold().await;
    new_term(&lc, 2).await.unwrap();
    become_leader(&lc, 2, 1, &[]).await.unwrap();
    lc
}

pub(super) async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}
