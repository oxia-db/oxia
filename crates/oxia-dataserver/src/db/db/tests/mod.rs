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

use buffa::{EnumValue, Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_common::crc::Checksum;
use oxia_common::feature::{self, Features};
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
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;
use oxia_runtime::{Runtime, Simulation};
use roble::roble_format::batch::Batch;
use roble::roble_format::key::Kind;
use roble::sim::SimFs;
use roble::{DefaultEnv, Fs, Options};

use super::records::feature_flag_key;
use super::*;
use crate::db::kvstore::tests::{Op, kv_metric, on_disk};
use crate::db::kvstore::{
    Comparison, Factory, FactoryOptions, GetBuf, IteratorOpts, StoreEnv, WriteBatch,
};
use crate::db::notifications::{NOTIFICATIONS_PREFIX, notification_key};
use crate::db::sequences::waiters::tests::{receive_now, received, sequences};
use crate::db::split_deferred_filter::tests::set_left_child_filter;
use crate::db::{
    NotificationBatches, Notifications, NotificationsReader, SplitFilter, TermOptions,
    notifications,
};

pub(crate) use self::fixtures::*;
pub(in crate::db) use self::golden::decode_key;
pub(crate) use self::golden::{GO_BATCH_FEATURES, go_batches};
