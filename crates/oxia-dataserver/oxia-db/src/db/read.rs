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

//! The reads.

use oxia_proto::io::oxia::proto::v1::{GetRequestView, GetResponse, KeyComparisonType};
use roble::Fs;

use super::inner::Inner;
use super::records::{decode_entry, set_found, set_not_found};
use crate::kvstore::{Comparison, GetBuf, IteratorConfig};
use crate::notifications::Cursor;
use crate::{DbError, NotificationBatches};

impl<F: Fs> Inner<F> {
    /// Reads the record that `request` asks for, and writes it to `response`:
    /// its version, its value if the request asks for it, and its key unless
    /// the comparison is EQUAL. The read leaves out the internal keys, but for
    /// EQUAL and the exact match of FLOOR (see [`Kv::get`]). `buf` is its
    /// working space.
    ///
    /// [`Kv::get`]: crate::kvstore::Kv::get
    pub(crate) async fn get(
        &self,
        request: &GetRequestView<'_>,
        buf: &mut GetBuf,
        response: &mut GetResponse,
    ) -> Result<(), DbError> {
        let comparison = match request.comparison_type.as_known() {
            Some(KeyComparisonType::EQUAL) => Comparison::Equal,
            Some(KeyComparisonType::FLOOR) => Comparison::Floor,
            Some(KeyComparisonType::CEILING) => Comparison::Ceiling,
            Some(KeyComparisonType::LOWER) => Comparison::Lower,
            Some(KeyComparisonType::HIGHER) => Comparison::Higher,
            None => {
                return Err(DbError::UnsupportedComparison(
                    request.comparison_type.to_i32(),
                ));
            }
        };
        if !self
            .kv
            .get(
                request.key,
                comparison,
                IteratorConfig::NO_INTERNAL_KEYS,
                buf,
            )
            .await?
        {
            set_not_found(response);
            return Ok(());
        }
        let entry = decode_entry(buf.key(), buf.value())?;
        let key = (comparison != Comparison::Equal).then_some(buf.key());
        set_found(response, key, &entry, request.include_value);
        Ok(())
    }
}

impl<F: Fs> Inner<F> {
    /// Reads into `batches` the next batches of `cursor`, at most 100, and
    /// moves it past them, once it waited for the first one, as Go's
    /// `ReadNextNotifications` reads once it waited.
    ///
    /// Returns `false`, without any batch, when the database retains none from
    /// there on, e.g. as the retention deleted them, after moving the cursor
    /// past the last batch committed: the reader waits for the next one,
    /// rather than reading again at once, busy-spinning.
    ///
    /// Fails with [`DbError::NotificationsTrimmed`] if the retention deleted
    /// batches from there on that the read would skip.
    pub(crate) async fn read_next_notifications(
        &self,
        cursor: &mut Cursor,
        batches: &mut NotificationBatches,
    ) -> Result<bool, DbError> {
        self.notifications_tracker
            .read_next(&self.kv, cursor, batches)
            .await
    }
}
