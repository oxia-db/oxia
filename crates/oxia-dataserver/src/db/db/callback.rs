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

use oxia_common::feature::Features;
use oxia_proto::io::oxia::proto::v1::{PutRequestView, Status};
use oxia_proto::proto::StorageEntryView;
use roble::Fs;

use super::error::DbError;
use crate::db::Notifications;
use crate::db::kvstore::WriteBatch;

/// What a write does besides the records it puts and deletes, as Go's
/// `UpdateOperationCallback`: the leader's keeps the shadow keys of the
/// sessions and the secondary indexes in step with the records. A write takes
/// it mutably, so that it keeps the buffers of its keys from one write to the
/// next (D39).
#[allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its core: their futures are not sent"
)]
pub trait UpdateCallback {
    /// The status of `put` before it is applied: OK, or the status that fails
    /// it. It changes nothing.
    fn validate_put(&self, put: &PutRequestView<'_>, features: Features) -> Status;

    /// Writes to `batch` what the put of `key` does besides its record: OK, or
    /// the status that fails it. `key` is the put's, or the one that its
    /// sequence generated, and `existing` the entry of the record that it
    /// replaces, if any.
    async fn on_put<F: Fs>(
        &mut self,
        batch: &mut WriteBatch<'_, F>,
        notifications: &mut Notifications,
        key: &[u8],
        put: &PutRequestView<'_>,
        existing: Option<&StorageEntryView<'_>>,
        features: Features,
    ) -> Result<Status, DbError>;

    /// Writes to `batch` what the deletion of the record at `key`, whose entry
    /// is `entry`, does besides deleting it.
    async fn on_delete<F: Fs>(
        &mut self,
        batch: &mut WriteBatch<'_, F>,
        notifications: &mut Notifications,
        key: &[u8],
        entry: &StorageEntryView<'_>,
        features: Features,
    ) -> Result<(), DbError>;
}

/// The callback of the writes that do nothing besides their records, as Go's
/// `NoOpCallback`.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoOpCallback;

impl UpdateCallback for NoOpCallback {
    fn validate_put(&self, _: &PutRequestView<'_>, _: Features) -> Status {
        Status::OK
    }

    async fn on_put<F: Fs>(
        &mut self,
        _: &mut WriteBatch<'_, F>,
        _: &mut Notifications,
        _: &[u8],
        _: &PutRequestView<'_>,
        _: Option<&StorageEntryView<'_>>,
        _: Features,
    ) -> Result<Status, DbError> {
        Ok(Status::OK)
    }

    async fn on_delete<F: Fs>(
        &mut self,
        _: &mut WriteBatch<'_, F>,
        _: &mut Notifications,
        _: &[u8],
        _: &StorageEntryView<'_>,
        _: Features,
    ) -> Result<(), DbError> {
        Ok(())
    }
}
