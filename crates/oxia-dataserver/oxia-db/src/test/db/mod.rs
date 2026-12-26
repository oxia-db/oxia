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

//! The tests of `db`, by behavior, with their fixtures, which the tests of
//! other modules use as well.

mod control_requests;
mod delete_range;
mod fixtures;
mod get;
mod golden;
mod harness;
mod list;
mod notification_batches;
mod process_write;
mod rejections;
mod requests;
mod sequential_keys;
mod state;
mod stores;
mod writes;

use std::future::poll_fn;
use std::path::Path;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::{fs, io};

use buffa::{EnumValue, Message, MessageView};
use oxia_checksum::Checksum;
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequest, DeleteRequest, GetRequest, GetRequestView, GetResponse, KeyComparisonType,
    ListRequest, ListRequestView, Notification, NotificationBatch, NotificationEntry,
    NotificationType, PutRequest, PutResponse, RangeScanRequest, RangeScanRequestView,
    SecondaryIndex, Status, Version, WriteRequest, WriteRequestView, WriteResponse,
};
use oxia_proto::proto::{
    ControlRequest, ControlRequestView, FeatureEnableRequest, LogEntryValue, RecordChecksumRequest,
    StorageEntry,
};
use oxia_proto::replication::{Feature, LogEntry};
use oxia_rt::Runtime;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::roble_format::batch::Batch;
use roble::roble_format::key::Kind;
use roble::sim::SimFs;
use roble::{DefaultEnv, Fs, Options, Wal};

use super::inner::DELETE_RANGE_THRESHOLD;
use super::records::feature_flag_key;
use super::term::read_term;
use super::*;
use crate::feature::{self, Features};
use crate::kvstore::tests::{Op, cold, kv_metric, on_disk};
use crate::kvstore::{Comparison, GetBuf, IteratorConfig, WriteBatch};
use crate::notifications::{NOTIFICATIONS_PREFIX, notification_key};
use crate::sequences::waiters::tests::{receive_now, received, sequences};
use crate::split::deferred_filter::tests::set_left_child_filter;
use crate::{
    Database, DatabaseReader, DbError, Factory, FactoryConfig, NewTermConfig, NotificationsReader,
    TermConfig, notifications,
};

pub use self::fixtures::*;
pub use self::golden::decode_key;
pub use self::golden::{GO_BATCH_FEATURES, go_batches};
pub use self::harness::{CapturedLogs, OnDisk, logged, logged_test, output};
pub use self::requests::*;
pub use self::stores::keys;
pub(crate) use self::stores::{Write, assert_writes, count_read_failures, new_kv, put_records};
pub use crate::sec_indexes::tests as sec_indexes;
