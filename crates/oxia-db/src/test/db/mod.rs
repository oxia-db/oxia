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
mod sequential_keys;
mod state;
mod writes;

use std::future::poll_fn;
use std::path::Path;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::{fs, io};

use crate::feature::{self, Features};
use buffa::{EnumValue, Message, MessageView};
use oxia_checksum::Checksum;
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequest, DeleteRequest, GetRequest, GetRequestView, GetResponse, KeyComparisonType,
    ListRequest, ListRequestView, Notification, NotificationBatch, NotificationEntry,
    NotificationType, PutRequest, PutRequestView, PutResponse, RangeScanRequest,
    RangeScanRequestView, SecondaryIndex, Status, Version, WriteRequest, WriteRequestView,
    WriteResponse,
};
use oxia_proto::proto::{
    ControlRequest, ControlRequestView, FeatureEnableRequest, LogEntryValue, RecordChecksumRequest,
    StorageEntry, StorageEntryView,
};
use oxia_proto::replication::{
    Feature, KeySortingType, LogEntry, NewTermOptions, NewTermOptionsView,
};
use oxia_rt::Runtime;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::roble_format::batch::Batch;
use roble::roble_format::key::Kind;
use roble::sim::SimFs;
use roble::{DefaultEnv, Fs, Options};

use super::records::feature_flag_key;
use super::*;
use crate::kvstore::tests::{Op, kv_metric, on_disk};
use crate::kvstore::{
    Comparison, Factory, FactoryOptions, GetBuf, IteratorOpts, StoreEnv, WriteBatch,
};
use crate::notifications::{NOTIFICATIONS_PREFIX, notification_key};
use crate::sequences::waiters::tests::{receive_now, received, sequences};
use crate::split_deferred_filter::tests::set_left_child_filter;
use crate::{
    NotificationBatches, Notifications, NotificationsReader, SplitFilter, TermOptions,
    notifications,
};

pub use self::fixtures::*;
pub use self::golden::decode_key;
pub use self::golden::{GO_BATCH_FEATURES, go_batches};
#[cfg(compio_sim)]
pub use self::harness::dst_test;
pub use self::harness::{CapturedLogs, OnDisk, logged, logged_test, output};
