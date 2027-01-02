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

//! What the tests ask a shard, and the reads and the writes of a client.

use std::rc::Rc;

use fanwal::Log as Wal;
use futures_util::future::LocalBoxFuture;
use futures_util::stream::LocalBoxStream;
use futures_util::{Stream, TryStreamExt, stream};
use oxia_async::{CancellationToken, Tasks};
use oxia_ds_db::{DatabaseReader, DbReader, INVALID_OFFSET, INVALID_TERM, Snapshot};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetResponse, GetSequenceUpdatesRequestView, ListRequestView,
    NotificationsRequestView, RangeScanRequestView, ReadRequestView, Status, WriteRequest,
    WriteResponse,
};
use oxia_proto::replication::Feature;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::error::ShardError;
use crate::log::Log;
use crate::log::tests::entry_id;
use crate::transport::ReplicationProvider;
use crate::{DirectorConfig, LeaderCount, Leadership, Shard, ShardLifecycle};
use crate::{
    Keys, NewTermConfig, Role, ShardControl, ShardReader, ShardReplication, ShardRole, ShardWriter,
    SplitRange,
};

/// Makes `call` to `shard` as the services do: it goes on to its end by itself, from now on, also if this is dropped.
pub fn called<F: Fs + 'static, R: ReplicationProvider + 'static, T: 'static>(
    shard: &Shard<F, R>,
    call: impl AsyncFnOnce(&Shard<F, R>) -> T + 'static,
) -> LocalBoxFuture<'static, T> {
    let shard = shard.clone();
    let tasks = Tasks::new(CancellationToken::new());
    let output = tasks.run(async move { call(&shard).await });
    Box::pin(async { output.await.expect("the call panicked") })
}

/// What a client reads goes to `on_next`, which ends the read as it fails.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// The responses to `requests`, or the error that the shard refuses them with.
    pub fn write_each<'a, E: From<ShardError> + 'a>(
        &'a self,
        requests: impl Stream<Item = Result<WriteRequest, E>> + 'a,
    ) -> LocalBoxStream<'a, Result<WriteResponse, E>> {
        let written = async move { self.write_stream(requests).await };
        Box::pin(stream::once(written).try_flatten())
    }

    pub async fn read_each(
        &self,
        request: &ReadRequestView<'_>,
        mut on_next: impl AsyncFnMut(&GetResponse) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let mut gets = self.read(request).await?;
        while let Some(response) = gets.next().await? {
            on_next(response).await?;
        }
        Ok(())
    }

    pub async fn list_each(
        &self,
        request: &ListRequestView<'_>,
        mut on_next: impl AsyncFnMut(&[u8]) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let mut keys = self.list(request).await?;
        while let Some(key) = keys.next().await? {
            on_next(key).await?;
        }
        Ok(())
    }

    pub async fn scan_each(
        &self,
        request: &RangeScanRequestView<'_>,
        mut on_next: impl AsyncFnMut(&GetResponse) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let mut records = self.range_scan(request).await?;
        while let Some(record) = records.next().await? {
            on_next(record).await?;
        }
        Ok(())
    }

    pub async fn get_sequence_updates(
        &self,
        request: &GetSequenceUpdatesRequestView<'_>,
        mut on_next: impl AsyncFnMut(&[u8]) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let mut last_keys = self.sequence_updates(request.key).await?;
        while let Some(key) = last_keys.next().await {
            on_next(key).await?;
        }
        Ok(())
    }

    pub async fn get_notifications(
        &self,
        request: &NotificationsRequestView<'_>,
        mut on_next: impl AsyncFnMut(i64, &[u8]) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let after = request.start_offset_exclusive;
        let mut notifications = self.notifications(after).await?;
        loop {
            let (offset, batch) = notifications.next().await?;
            on_next(offset, batch).await?;
        }
    }

    /// A read in progress of a client, unless the shard refuses it, as it does any other.
    pub async fn reading(&self) -> Result<Keys<F>, ShardError> {
        self.list(&ListRequestView::default()).await
    }

    /// Writes `request`, and waits for its answer.
    pub async fn write_and_wait(&self, request: WriteRequest) -> Result<WriteResponse, ShardError> {
        self.write(request).await?.await
    }
}

/// What the tests ask a shard, which answers once the changes sent before have ended. One that no
/// call opened, or that is closed, looks like one that is no member.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// Whether `other` is a handle of the same shard.
    pub fn is_same(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.inner, &other.inner)
    }

    pub fn id(&self) -> i64 {
        self.inner.context.id
    }

    /// Waits for the changes asked for before, and opens nothing. Returns whether the files of the shard are open.
    pub(crate) async fn settle(&self) -> bool {
        // As the changes do, whose tasks have it in the order in which they started
        let shard = self.clone();
        let settled = self
            .inner
            .tasks
            .run(async move { drop(shard.inner.control.lock().await) });
        let _ = settled.await;
        self.inner.state.borrow().is_open()
    }

    /// Leads as the slot has it: it waits for its followers no longer than this call lasts.
    pub async fn lead(&self, leadership: Leadership) -> Result<(), ShardError> {
        let ctx = CancellationToken::new();
        let _ends_with_the_call = ctx.clone().drop_guard();
        called(self, async move |shard| {
            shard.become_leader(&ctx, leadership).await
        })
        .await
    }

    /// Serves the stream of a leader until it ends, with how it does.
    pub async fn append_until_end(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let started = called(self, async move |shard| {
            shard.append_entries(term, split, requests, replies).await
        });
        started.await?.await.unwrap_or(Err(ShardError::StreamEnded))
    }

    /// The database and the log.
    async fn storage(&self) -> Option<(DbReader<F>, Log)> {
        if !self.settle().await {
            return None;
        }
        let (db, log) = self.inner.context.files.borrow().clone()?;
        Some((db.upgrade()?, log))
    }

    /// Opens the shard, if no call did yet, with `key_sorting` if its database is new, and returns
    /// its term, or -1 without one. It asks for a term before all others, which an open shard
    /// refuses, unchanged.
    pub async fn open(&self, key_sorting: Option<Encoder>) -> Result<i64, ShardError> {
        let config = NewTermConfig {
            key_sorting,
            ..NewTermConfig::default()
        };
        let refused = self.new_term(Some(i64::MIN), Some(config)).await;
        match refused.expect_err("no shard takes this term") {
            ShardError::TermInvalid { current, .. } => Ok(current),
            error => Err(error),
        }
    }

    /// Has the leader of `term` truncate the log after `offset`, whatever the terms of its entries. Returns
    /// the offset of the last one left.
    pub async fn truncate_after(&self, term: i64, offset: i64) -> Result<i64, ShardError> {
        let last = self.truncate(term, entry_id(INVALID_TERM, offset)).await?;
        Ok(last.offset)
    }

    pub async fn settled_role(&self) -> Role {
        self.settle().await;
        self.role()
    }

    pub async fn term(&self) -> i64 {
        self.settle().await;
        self.inner.state.borrow().term()
    }

    /// A reader of the database, which the shard then waits for as it closes it.
    pub(crate) async fn db(&self) -> Option<DbReader<F>> {
        self.storage().await.map(|(db, _)| db)
    }

    /// A snapshot of the database, as a leader takes one for a follower.
    pub async fn snapshot(&self) -> Snapshot<F> {
        self.db().await.unwrap().snapshot().await.unwrap()
    }

    pub(crate) async fn log(&self) -> Log {
        self.storage().await.expect("the shard is open").1
    }

    /// fanwal's own handle on the log.
    pub(crate) async fn wal(&self) -> Wal {
        self.log().await.wal().clone()
    }

    /// The offset of the last entry applied.
    pub async fn applied_offset(&self) -> i64 {
        let storage = self.storage().await;
        storage.map_or(INVALID_OFFSET, |(_, log)| log.applied_offset())
    }

    pub async fn has_feature(&self, feature: Feature) -> bool {
        let db = self.db().await;
        db.is_some_and(|db| db.features().contains(feature))
    }

    pub(crate) async fn flush_db(&self) {
        self.db().await.unwrap().flush().await.unwrap();
    }

    /// Closes the log under the shard: its writes then fail, and its close.
    pub async fn close_log(&self) {
        self.wal().await.close().await.unwrap();
    }

    /// The value of the record at `key`, or `None` if there is none.
    pub async fn value_of(&self, key: &[u8]) -> Option<Vec<u8>> {
        let request = GetRequest {
            key: key.to_vec(),
            include_value: true,
            ..GetRequest::default()
        };
        let db = self.db().await.unwrap();
        let response = oxia_ds_db::tests::get(&db, &request).await.unwrap();
        (response.status == Status::OK).then(|| response.value.unwrap_or_default())
    }
}

/// The shard `id` of `namespace`, with `config`, which no director holds: its close alone ends it.
pub(crate) fn new_shard<F: Fs + 'static, R: ReplicationProvider + 'static>(
    id: i64,
    namespace: &str,
    config: DirectorConfig<F, R>,
) -> Shard<F, R> {
    Shard::new(CancellationToken::new(), id, namespace, Rc::new(config))
}

/// Counts one more shard among the `leaders` of a slot, until what this returns is dropped.
pub fn count_leader(leaders: &LeaderCount) -> impl Sized + use<> {
    struct Leads(LeaderCount);

    impl Drop for Leads {
        fn drop(&mut self) {
            self.0.add(-1);
        }
    }

    leaders.add(1);
    Leads(leaders.clone())
}
