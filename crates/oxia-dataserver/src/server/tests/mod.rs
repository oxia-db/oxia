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

//! The tests start servers on ports of 127.0.0.1, and call them through h2,
//! from a runtime of compio's on the test's thread. The test closes a server
//! on another thread when it has calls to read meanwhile.

use std::cell::RefCell;
use std::fs::{self, File};
use std::future::pending;
use std::net::{Ipv4Addr, TcpListener as StdListener};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Command;
use std::rc::Rc;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::task::{Context, Poll, ready};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{io, thread};

use buffa::{Message, MessageView};
use bytes::Bytes;
use compio::net::TcpStream;
use compio_io::compat::AsyncStream;
use futures_io::AsyncBufRead;
use h2::RecvStream;
use h2::client::{ResponseFuture, SendRequest};
use http::HeaderMap;
use oxia_common::compare::Encoder;
use oxia_common::constant::{DEFAULT_NAMESPACE, ProtocolError};
use oxia_common::hash::xxh332;
use oxia_common::rpc::auth::{
    AuthOptions, METADATA_AUTHORIZATION_KEY, PROVIDER_OIDC, ProviderError, TOKEN_PREFIX,
};
use oxia_common::rpc::client_pool::ClientPool;
use oxia_common::rpc::connection::{Dialer, TcpDialer};
use oxia_common::rpc::grpc::{Code, MessageDeframer, Status};
use oxia_common::security::{TlsError, TlsOptions};
use oxia_proto::grpc::health::v1::HealthCheckResponse;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::io::oxia::proto::v1::{
    CreateSessionRequest, GetRequest, GetRequestView, GetResponse, Int32HashRange,
    NamespaceShardsAssignment, ReadRequest as PbReadRequest, ReadResponse, ShardAssignment,
    ShardAssignments, ShardAssignmentsRequest, Status as PbStatus, WriteRequest as PbWriteRequest,
    WriteResponse,
};
use oxia_proto::replication::{
    AddFollowerRequest, AddFollowerResponse, BecomeLeaderRequest, BecomeLeaderResponse, EntryId,
    Feature, FreezeShardRequest, FreezeShardResponse, GetStatusRequest, GetStatusResponse,
    HandshakeResponse, HandshakeStatus, LogEntryView, NewTermOptions, NewTermRequest,
    NewTermResponse, RemoveObserverRequest, RemoveObserverResponse,
};
use oxia_runtime::{Runtime, dst};
use roble::FileFs;
use roble::sim::SimFs;
use rustix::io::Errno;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::{Barrier, Semaphore};

use super::core_parts::{Assignments, CloseShared, InstanceId};
use super::server::start_cores;
use super::*;
use crate::controller::statemachine::apply_log_entry;
use crate::controller::statemachine::tests::write_entry;
use crate::db::kvstore::{self, GetBuf, StoreEnv};
use crate::db::tests::{put, puts};
use crate::db::{Db, NoOpCallback};
use crate::manifest::Manifest;
use crate::option::Options;
use crate::router::no_shard::tests::ok;
use crate::router::service::tests::{
    FakeShard, Task, answer, drop_call, expected, serving, serving_and_closing, start,
};
use crate::router::shards::Entry;
use crate::router::stream::ShardEnd;
use crate::rpc::rpc_provider::tests::FakeReplicationRpc;
use crate::tests::{OnDisk, output};
use crate::wal::{self, CommitOffsetProvider, INVALID_OFFSET, Wal};

mod close;
mod fixtures;
mod host;
mod metrics;
mod options;
mod replication;
mod security;
mod start;
