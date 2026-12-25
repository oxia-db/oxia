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

use std::future::pending;
use std::pin::{Pin, pin};

use oxia_db::tests::{Stores, get, get_value, poll_now, put, puts, simulate, write};
use oxia_key::compare::Encoder;
use roble::sim::SimFs;

use super::*;

async fn open(stores: &Stores) -> StateMachine<SimFs> {
    StateMachine::new(stores.open(Encoder::Natural).await)
}

/// A stream of a client that never ends on its own.
fn stream(
    state_machine: &StateMachine<SimFs>,
) -> Pin<Box<impl Future<Output = Result<(), ShardError>> + use<>>> {
    let state_machine = state_machine.clone();
    Box::pin(async move { state_machine.until_ended(pending()).await })
}

async fn value(state_machine: &StateMachine<SimFs>, key: &str) -> Option<Vec<u8>> {
    let response = get(state_machine, &get_value(key)).await.unwrap();
    response.value
}

/// The close waits for the read that still has a handle, and the database that opens after
/// it has every write.
#[test]
fn it_closes_once_every_other_handle_is_dropped() {
    simulate(async |stores| {
        let sm = open(&stores).await;
        write(&sm, &puts(vec![put("a", "1")]), 0).await.unwrap();
        let reading = sm.clone();
        assert_eq!(format!("{sm:?}"), "StateMachine { handles: 2, .. }");

        let mut close = pin!(sm.close());
        assert!(poll_now(close.as_mut()).is_pending());
        assert_eq!(value(&reading, "a").await.as_deref(), Some(&b"1"[..]));
        drop(reading);
        close.await.unwrap();

        let sm = open(&stores).await;
        assert_eq!(value(&sm, "a").await.as_deref(), Some(&b"1"[..]));
        sm.close().await.unwrap();
    });
}

#[test]
fn it_ends_the_streams_of_the_clients_as_another_member_leads_and_as_it_closes() {
    simulate(async |stores| {
        let sm = open(&stores).await;
        assert_eq!(sm.until_ended(async { 7 }).await.unwrap(), 7);

        let mut old = stream(&sm);
        assert!(poll_now(old.as_mut()).is_pending());
        sm.end_streams();
        let error = old.await.unwrap_err();
        assert!(matches!(error, ShardError::Closed), "{error}");

        // Those of the next leader's term go on, until the database closes
        let mut new = stream(&sm);
        assert!(poll_now(new.as_mut()).is_pending());
        let (streamed, closed) = tokio::join!(new, sm.close());
        assert!(matches!(streamed, Err(ShardError::Closed)));
        closed.unwrap();
    });
}

/// The log flushes the writes that it trims, which a crash then keeps. It holds no handle:
/// the database closes without waiting for it, and has nothing left to flush.
#[test]
fn the_log_flushes_the_database_while_it_is_open() {
    simulate(async |stores| {
        let sm = open(&stores).await;
        let flush = sm.flush_before_trim();
        write(&sm, &puts(vec![put("flushed", "1")]), 0)
            .await
            .unwrap();
        flush().await.unwrap();
        write(&sm, &puts(vec![put("lost", "1")]), 1).await.unwrap();
        stores.fs.crash();
        std::mem::forget(sm);

        let sm = StateMachine::new(
            Db::open(&stores.cold_factory(), oxia_db::tests::NAMESPACE, 1, None)
                .await
                .unwrap(),
        );
        assert_eq!(value(&sm, "flushed").await.as_deref(), Some(&b"1"[..]));
        assert_eq!(value(&sm, "lost").await, None);

        let flush = sm.flush_before_trim();
        write(&sm, &puts(vec![put("lost", "1")]), 1).await.unwrap();
        stores.fs.fail_at(1);
        let error = flush().await.unwrap_err();
        stores.fs.stop_failing();
        assert!(error.to_string().contains("simulated failure"), "{error}");
        let _ = sm.close().await;
        flush().await.unwrap();
    });
}

#[test]
fn it_removes_its_files_once_every_other_handle_is_dropped() {
    simulate(async |stores| {
        let sm = open(&stores).await;
        write(&sm, &puts(vec![put("a", "1")]), 0).await.unwrap();
        let reading = sm.clone();
        let mut delete = pin!(sm.delete());
        assert!(poll_now(delete.as_mut()).is_pending());
        drop(reading);
        delete.await.unwrap();

        let sm = open(&stores).await;
        assert_eq!(value(&sm, "a").await, None);
        sm.close().await.unwrap();
    });
}
