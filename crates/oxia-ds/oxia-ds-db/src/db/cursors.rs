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
//! the request names one. It has a reader of its own, so that whoever has the read has all of it,
//! and ends it by dropping it. Between two results the cursor lies in a [`Place`], where the
//! database takes it as it closes: the read ends then, with [`DbError::Closed`].
//!
//! A read lets its cursor go with its last result, or as it says that there is no other. One that
//! fails, or whose `next` is dropped before it ends, gives nothing more.

use std::{mem, slice};

use oxia_proto::io::oxia::proto::v1::{
    GetRequestView, GetResponse, ListRequestView, RangeScanRequestView, ReadRequestView,
};
use roble::{FileFs, Fs};

use super::in_progress::Place;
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
    /// The reader of the gets that are left, until there is none.
    db: Option<Place<DbReader<F>>>,
    requests: slice::Iter<'request, GetRequestView<'request>>,
    buf: GetBuf,
    index_buf: IndexGetBuf,
    /// A get writes every field of it, in the buffers that the gets before it grew (D39).
    response: GetResponse,
}

impl<'request, F: Fs> Gets<'request, F> {
    /// Those of `request`, which `db` reads.
    pub(super) fn new(db: &DbReader<F>, request: &'request ReadRequestView<'request>) -> Self {
        Gets {
            db: Some(db.inner.in_progress.gets.add(db.clone())),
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
    /// Those of the store, [`DbError::UnsupportedComparison`], and [`DbError::Closed`]: the database
    /// closes, even if the request has no get.
    pub async fn next(&mut self) -> Result<Option<&GetResponse>, DbError> {
        let Some(place) = &self.db else {
            return Ok(None);
        };
        let db = place.take()?;
        let Some(get) = self.requests.next() else {
            self.db = None;
            return Ok(None);
        };
        if get.secondary_index_name.is_some() {
            secondary_index_get(&db, get, &mut self.index_buf, &mut self.response).await?;
        } else {
            let (buf, response) = (&mut self.buf, &mut self.response);
            db.inner.get(get, buf, response).await?;
        }
        if self.requests.len() == 0 {
            self.db = None;
        } else {
            place.put(db)?;
        }
        Ok(Some(&self.response))
    }
}

/// The keys of a list, in their order.
#[derive(Debug)]
pub struct Keys<F: Fs = FileFs> {
    /// The iterator, until there is no other key.
    it: Option<Place<KeyIter<F>>>,
    /// Whether `next` gave the key that the iterator is on.
    given: bool,
    is_end_inclusive: bool,
    /// The key that `next` gave last: the iterator is back in its place.
    key: Vec<u8>,
}

/// The iterator of a list. It is boxed, as the read takes it out and puts it back at each key.
#[derive(Debug)]
pub(super) enum KeyIter<F: Fs> {
    Records(Box<ListIter<F>>),
    Index(Box<IndexListIter<F>>),
}

impl<F: Fs> Keys<F> {
    /// Those in the range of `request`, which `db` reads.
    pub(super) async fn new(
        db: &DbReader<F>,
        request: &ListRequestView<'_>,
    ) -> Result<Self, DbError> {
        let it = if request.secondary_index_name.is_some() {
            KeyIter::Index(Box::new(secondary_index_list(db, request).await?))
        } else {
            KeyIter::Records(Box::new(db.list_records(request).await?))
        };
        Ok(Keys {
            is_end_inclusive: it.is_end_inclusive(),
            it: Some(db.inner.in_progress.lists.add(it)),
            given: false,
            key: Vec::new(),
        })
    }

    /// Whether the end of the range is a part of it: the request asks for it, and only a shard with
    /// `FEATURE_RANGE_END_INCLUSIVE` does as it asks.
    #[must_use]
    pub fn is_end_inclusive(&self) -> bool {
        self.is_end_inclusive
    }

    /// The next key, or none after the last one.
    ///
    /// # Errors
    ///
    /// Those of the store, and [`DbError::Closed`]: the database closes.
    pub async fn next(&mut self) -> Result<Option<&[u8]>, DbError> {
        let Some(place) = &self.it else {
            return Ok(None);
        };
        let mut it = place.take()?;
        if mem::replace(&mut self.given, true) {
            it.next().await?;
        }
        let Some(key) = it.key() else {
            self.it = None;
            return Ok(None);
        };
        self.key.clear();
        self.key.extend_from_slice(key);
        place.put(it)?;
        Ok(Some(&self.key))
    }
}

impl<F: Fs> KeyIter<F> {
    fn is_end_inclusive(&self) -> bool {
        match self {
            KeyIter::Records(it) => it.is_end_inclusive(),
            KeyIter::Index(it) => it.is_end_inclusive(),
        }
    }

    /// The key that it is on, or none past the last one.
    fn key(&self) -> Option<&[u8]> {
        match self {
            KeyIter::Records(it) => it.is_valid().then(|| it.key()),
            KeyIter::Index(it) => it.is_valid().then(|| it.key()),
        }
    }

    async fn next(&mut self) -> Result<bool, DbError> {
        match self {
            KeyIter::Records(it) => it.next().await,
            KeyIter::Index(it) => it.next().await,
        }
    }
}

/// The records of a range scan, in their order.
#[derive(Debug)]
pub struct Records<F: Fs = FileFs> {
    /// The iterator, until there is no other record.
    it: Option<Place<RecordIter<F>>>,
    /// Whether `next` gave the record that the iterator is on.
    given: bool,
    is_end_inclusive: bool,
    /// The record that `next` gave last: the iterator is back in its place. Each writes every field
    /// of it, in the buffers that the records before it grew (D39).
    record: GetResponse,
}

/// The iterator of a range scan, boxed as a [`KeyIter`].
#[derive(Debug)]
pub(super) enum RecordIter<F: Fs> {
    Records(Box<RangeScanIter<F>>),
    Index(Box<IndexRangeScanIter<F>>),
}

impl<F: Fs> Records<F> {
    /// Those in the range of `request`, which `db` reads.
    pub(super) async fn new(
        db: &DbReader<F>,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Self, DbError> {
        let it = if request.secondary_index_name.is_some() {
            RecordIter::Index(Box::new(secondary_index_range_scan(db, request).await?))
        } else {
            RecordIter::Records(Box::new(db.scan_records(request).await?))
        };
        Ok(Records {
            is_end_inclusive: it.is_end_inclusive(),
            it: Some(db.inner.in_progress.scans.add(it)),
            given: false,
            record: GetResponse::default(),
        })
    }

    /// Whether the end of the range is a part of it, as [`Keys::is_end_inclusive`].
    #[must_use]
    pub fn is_end_inclusive(&self) -> bool {
        self.is_end_inclusive
    }

    /// The next record, or none after the last one.
    ///
    /// # Errors
    ///
    /// Those of the store, and [`DbError::Closed`]: the database closes.
    pub async fn next(&mut self) -> Result<Option<&GetResponse>, DbError> {
        let Some(place) = &self.it else {
            return Ok(None);
        };
        let mut it = place.take()?;
        if mem::replace(&mut self.given, true) {
            it.next().await?;
        }
        if !it.is_valid() {
            self.it = None;
            return Ok(None);
        }
        it.record(&mut self.record)?;
        place.put(it)?;
        Ok(Some(&self.record))
    }
}

impl<F: Fs> RecordIter<F> {
    fn is_end_inclusive(&self) -> bool {
        match self {
            RecordIter::Records(it) => it.is_end_inclusive(),
            RecordIter::Index(it) => it.is_end_inclusive(),
        }
    }

    fn is_valid(&self) -> bool {
        match self {
            RecordIter::Records(it) => it.is_valid(),
            RecordIter::Index(it) => it.is_valid(),
        }
    }

    /// Writes the record that it is on to `record`.
    fn record(&mut self, record: &mut GetResponse) -> Result<(), DbError> {
        match self {
            RecordIter::Records(it) => it.record(record),
            RecordIter::Index(it) => {
                mem::swap(it.record_mut(), record);
                Ok(())
            }
        }
    }

    async fn next(&mut self) -> Result<bool, DbError> {
        match self {
            RecordIter::Records(it) => it.next().await,
            RecordIter::Index(it) => it.next().await,
        }
    }
}

#[cfg(test)]
#[path = "../test/db/cursors.rs"]
mod tests;
