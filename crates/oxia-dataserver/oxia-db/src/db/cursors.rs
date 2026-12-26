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
//! the request names one.

use std::{mem, slice};

use oxia_proto::io::oxia::proto::v1::{
    GetRequestView, GetResponse, ListRequestView, RangeScanRequestView, ReadRequestView,
};
use roble::{FileFs, Fs};

use super::{Db, ListIter, RangeScanIter};
use crate::DbError;
use crate::kvstore::GetBuf;
use crate::sec_indexes::{
    IndexGetBuf, IndexListIter, IndexRangeScanIter, secondary_index_get, secondary_index_list,
    secondary_index_range_scan,
};

impl<F: Fs> Db<F> {
    /// The records of the gets of `request`, in their order, each through its index if it names
    /// one.
    #[must_use]
    pub fn read<'a>(&'a self, request: &'a ReadRequestView<'a>) -> Gets<'a, F> {
        Gets {
            db: self,
            requests: request.gets.iter(),
            buf: GetBuf::new(),
            index_buf: IndexGetBuf::default(),
            response: GetResponse::default(),
        }
    }

    /// The keys in the range of `request`, through its index if it names one.
    ///
    /// # Errors
    ///
    /// Those of the store.
    pub async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<'_, F>, DbError> {
        let it = if request.secondary_index_name.is_some() {
            KeyIter::Index(secondary_index_list(self, request).await?)
        } else {
            KeyIter::Records(self.list_records(request).await?)
        };
        Ok(Keys { it, given: false })
    }

    /// The records in the range of `request`, through its index if it names one.
    ///
    /// # Errors
    ///
    /// Those of the store.
    pub async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<'_, F>, DbError> {
        let it = if request.secondary_index_name.is_some() {
            RecordIter::Index(secondary_index_range_scan(self, request).await?)
        } else {
            RecordIter::Records(self.scan_records(request).await?, GetResponse::default())
        };
        Ok(Records { it, given: false })
    }
}

/// The records of the gets of a read, in the order of the gets.
#[derive(Debug)]
pub struct Gets<'a, F: Fs = FileFs> {
    db: &'a Db<F>,
    requests: slice::Iter<'a, GetRequestView<'a>>,
    buf: GetBuf,
    index_buf: IndexGetBuf,
    /// A get writes every field of it, in the buffers that the gets before it grew (D39).
    response: GetResponse,
}

impl<F: Fs> Gets<'_, F> {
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
            secondary_index_get(self.db, get, &mut self.index_buf, &mut self.response).await?;
        } else {
            self.db.get(get, &mut self.buf, &mut self.response).await?;
        }
        Ok(Some(&self.response))
    }
}

/// The keys of a list, in their order.
#[derive(Debug)]
pub struct Keys<'a, F: Fs = FileFs> {
    it: KeyIter<'a, F>,
    /// Whether `next` gave the key that the iterator is on.
    given: bool,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a list has one, on its own frame: a box would take an allocation"
)]
enum KeyIter<'a, F: Fs> {
    Records(ListIter<'a, F>),
    Index(IndexListIter<'a, F>),
}

impl<F: Fs> Keys<'_, F> {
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
pub struct Records<'a, F: Fs = FileFs> {
    it: RecordIter<'a, F>,
    /// Whether `next` gave the record that the iterator is on.
    given: bool,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a scan has one, on its own frame: a box would take an allocation"
)]
enum RecordIter<'a, F: Fs> {
    /// With the record that it is on, which writes every field, in the buffers that the
    /// records before it grew (D39).
    Records(RangeScanIter<'a, F>, GetResponse),
    Index(IndexRangeScanIter<'a, F>),
}

impl<F: Fs> Records<'_, F> {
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
