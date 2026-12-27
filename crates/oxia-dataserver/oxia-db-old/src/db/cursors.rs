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

//! The reads of the clients: a cursor for each, over the records, or through a secondary index if
//! the request names one. It has a reader of its own, so that whoever has the cursor has all of the
//! read, and ends it by dropping it.

use std::{mem, slice};

use oxia_proto::io::oxia::proto::v1::{
    GetRequestView, GetResponse, ListRequestView, RangeScanRequestView, ReadRequestView,
};
use roble::{FileFs, Fs};

use super::iter::{ListIter, RangeScanIter};
use crate::kvstore::GetBuf;
use crate::sec_indexes::{
    IndexGetBuf, IndexListIter, IndexRangeScanIter, secondary_index_get, secondary_index_list,
    secondary_index_range_scan,
};
use crate::{DbError, DbReader};

/// The records of the gets of a read, in the order of the gets.
#[derive(Debug)]
pub struct Gets<'request, F: Fs = FileFs> {
    db: DbReader<F>,
    requests: slice::Iter<'request, GetRequestView<'request>>,
    buf: GetBuf,
    index_buf: IndexGetBuf,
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
            index_buf: IndexGetBuf::default(),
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
        if get.secondary_index_name.is_some() {
            secondary_index_get(&self.db, get, &mut self.index_buf, &mut self.response).await?;
        } else {
            self.db
                .inner
                .get(get, &mut self.buf, &mut self.response)
                .await?;
        }
        Ok(Some(&self.response))
    }
}

/// The keys of a list, in their order.
#[derive(Debug)]
pub struct Keys<F: Fs = FileFs> {
    it: KeyIter<F>,
    /// Whether `next` gave the key that the iterator is on.
    given: bool,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a list has one, on its own frame: a box would take an allocation"
)]
enum KeyIter<F: Fs> {
    Records(ListIter<F>),
    Index(IndexListIter<F>),
}

impl<F: Fs> Keys<F> {
    /// Those in the range of `request`, which `db` reads.
    pub(super) async fn new(
        db: &DbReader<F>,
        request: &ListRequestView<'_>,
    ) -> Result<Self, DbError> {
        let it = if request.secondary_index_name.is_some() {
            KeyIter::Index(secondary_index_list(db, request).await?)
        } else {
            KeyIter::Records(db.list_records(request).await?)
        };
        Ok(Keys { it, given: false })
    }

    /// Whether the end of the range is a part of it: the request asks for it, and only a shard with
    /// `FEATURE_RANGE_END_INCLUSIVE` does as it asks.
    #[must_use]
    pub fn is_end_inclusive(&self) -> bool {
        match &self.it {
            KeyIter::Records(it) => it.is_end_inclusive(),
            KeyIter::Index(it) => it.is_end_inclusive(),
        }
    }

    /// The next key, or none after the last one.
    ///
    /// # Errors
    ///
    /// Those of the store.
    pub async fn next(&mut self) -> Result<Option<&[u8]>, DbError> {
        let moves = mem::replace(&mut self.given, true);
        match &mut self.it {
            KeyIter::Records(it) => {
                if moves {
                    it.next().await?;
                }
                Ok(it.is_valid().then(|| it.key()))
            }
            KeyIter::Index(it) => {
                if moves {
                    it.next().await?;
                }
                Ok(it.is_valid().then(|| it.key()))
            }
        }
    }
}

/// The records of a range scan, in their order.
#[derive(Debug)]
pub struct Records<F: Fs = FileFs> {
    it: RecordIter<F>,
    /// Whether `next` gave the record that the iterator is on.
    given: bool,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a scan has one, on its own frame: a box would take an allocation"
)]
enum RecordIter<F: Fs> {
    /// With the record that it is on, which writes every field, in the buffers that the
    /// records before it grew (D39).
    Records(RangeScanIter<F>, GetResponse),
    Index(IndexRangeScanIter<F>),
}

impl<F: Fs> Records<F> {
    /// Those in the range of `request`, which `db` reads.
    pub(super) async fn new(
        db: &DbReader<F>,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Self, DbError> {
        let it = if request.secondary_index_name.is_some() {
            RecordIter::Index(secondary_index_range_scan(db, request).await?)
        } else {
            RecordIter::Records(db.scan_records(request).await?, GetResponse::default())
        };
        Ok(Records { it, given: false })
    }

    /// Whether the end of the range is a part of it, as [`Keys::is_end_inclusive`].
    #[must_use]
    pub fn is_end_inclusive(&self) -> bool {
        match &self.it {
            RecordIter::Records(it, _) => it.is_end_inclusive(),
            RecordIter::Index(it) => it.is_end_inclusive(),
        }
    }

    /// The next record, or none after the last one.
    ///
    /// # Errors
    ///
    /// Those of the store.
    pub async fn next(&mut self) -> Result<Option<&GetResponse>, DbError> {
        let moves = mem::replace(&mut self.given, true);
        match &mut self.it {
            RecordIter::Records(it, record) => {
                if moves {
                    it.next().await?;
                }
                if !it.is_valid() {
                    return Ok(None);
                }
                it.record(record)?;
                Ok(Some(record))
            }
            RecordIter::Index(it) => {
                if moves {
                    it.next().await?;
                }
                Ok(it.is_valid().then(|| it.record()))
            }
        }
    }
}

#[cfg(test)]
#[path = "../test/db/cursors.rs"]
mod tests;
