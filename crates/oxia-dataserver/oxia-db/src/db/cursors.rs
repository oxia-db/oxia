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

//! The reads of the clients: a cursor for each, over the records. It has a reader of its own, so
//! that whoever has the cursor has all of the read, and ends it by dropping it.

use std::{mem, slice};

use oxia_proto::io::oxia::proto::v1::{
    GetRequestView, GetResponse, ListRequestView, RangeScanRequestView, ReadRequestView,
};
use roble::{FileFs, Fs};

use super::iter::{ListIter, RangeScanIter};
use crate::kvstore::GetBuf;
use crate::{DbError, DbReader};

/// The records of the gets of a read, in the order of the gets.
#[derive(Debug)]
pub struct Gets<'request, F: Fs = FileFs> {
    db: DbReader<F>,
    requests: slice::Iter<'request, GetRequestView<'request>>,
    buf: GetBuf,
    /// A get writes every field of it, in the buffers that the gets before it grew (D39).
    response: GetResponse,
}

impl<'request, F: Fs> Gets<'request, F> {
    /// Those of `request`, which `db` reads.
    pub(super) fn new(db: DbReader<F>, request: &'request ReadRequestView<'request>) -> Self {
        Gets {
            db,
            requests: request.gets.iter(),
            buf: GetBuf::new(),
            response: GetResponse::default(),
        }
    }

    /// Reads the record of the next get, or none after the last one.
    ///
    /// # Errors
    ///
    /// Those of the store, and [`DbError::UnsupportedComparison`].
    pub async fn next(&mut self) -> Result<Option<&GetResponse>, DbError> {
        let Some(get) = self.requests.next() else {
            return Ok(None);
        };
        self.db
            .inner
            .get(get, &mut self.buf, &mut self.response)
            .await?;
        Ok(Some(&self.response))
    }
}

/// The keys of a list, in their order.
#[derive(Debug)]
pub struct Keys<F: Fs = FileFs> {
    it: ListIter<F>,
    /// Whether `next` gave the key that the iterator is on.
    given: bool,
}

impl<F: Fs> Keys<F> {
    /// Those in the range of `request`, which `db` reads.
    pub(super) async fn new(
        db: &DbReader<F>,
        request: &ListRequestView<'_>,
    ) -> Result<Self, DbError> {
        let it = db.list_records(request).await?;
        Ok(Keys { it, given: false })
    }

    /// Whether the end of the range is a part of it: the request asks for it, and only a shard with
    /// `FEATURE_RANGE_END_INCLUSIVE` does as it asks.
    #[must_use]
    pub fn is_end_inclusive(&self) -> bool {
        self.it.is_end_inclusive()
    }

    /// The next key, or none after the last one.
    ///
    /// # Errors
    ///
    /// Those of the store.
    pub async fn next(&mut self) -> Result<Option<&[u8]>, DbError> {
        if mem::replace(&mut self.given, true) {
            self.it.next().await?;
        }
        Ok(self.it.is_valid().then(|| self.it.key()))
    }
}

/// The records of a range scan, in their order.
#[derive(Debug)]
pub struct Records<F: Fs = FileFs> {
    it: RangeScanIter<F>,
    /// The record that it is on, which writes every field, in the buffers that the records
    /// before it grew (D39).
    record: GetResponse,
    /// Whether `next` gave the record that the iterator is on.
    given: bool,
}

impl<F: Fs> Records<F> {
    /// Those in the range of `request`, which `db` reads.
    pub(super) async fn new(
        db: &DbReader<F>,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Self, DbError> {
        Ok(Records {
            it: db.scan_records(request).await?,
            record: GetResponse::default(),
            given: false,
        })
    }

    /// Whether the end of the range is a part of it, as [`Keys::is_end_inclusive`].
    #[must_use]
    pub fn is_end_inclusive(&self) -> bool {
        self.it.is_end_inclusive()
    }

    /// The next record, or none after the last one.
    ///
    /// # Errors
    ///
    /// Those of the store.
    pub async fn next(&mut self) -> Result<Option<&GetResponse>, DbError> {
        if mem::replace(&mut self.given, true) {
            self.it.next().await?;
        }
        if !self.it.is_valid() {
            return Ok(None);
        }
        self.it.record(&mut self.record)?;
        Ok(Some(&self.record))
    }
}

#[cfg(test)]
#[path = "../test/db/cursors.rs"]
mod tests;
