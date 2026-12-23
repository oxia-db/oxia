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
use std::process::Command;
use std::rc::Rc;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{io, thread};

use buffa::{Message, MessageView};
use bytes::Bytes;
use compio::net::TcpStream;
use http::HeaderMap;
use oxia_auth::{
    AuthOptions, METADATA_AUTHORIZATION_KEY, PROVIDER_OIDC, ProviderError, TOKEN_PREFIX,
};
use oxia_config::DEFAULT_NAMESPACE;
use oxia_error::ProtocolError;
use oxia_key::compare::Encoder;
use oxia_key::hash::xxh332;
use oxia_rpc::client::{Client as RpcClient, ClientPool, build_endpoint};

use oxia_error::{Code, Status};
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
use oxia_rt::Runtime;
use oxia_tls::{TlsError, TlsOptions};
use roble::FileFs;
use roble::sim::SimFs;
use rustix::io::Errno;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::{Barrier, Semaphore};

use super::core_parts::{Assignments, CloseShared, InstanceId};
use super::server::start_cores;
use super::*;
use crate::manifest::Manifest;
use crate::option::Options;
use crate::router::no_shard::tests::ok;
use crate::router::service::tests::{
    Client, FakeShard, Response, Task, answer, client_of, drop_call, expected, serving,
    serving_and_closing, start,
};
use crate::router::shards::Entry;
use crate::router::stream::ShardEnd;
use crate::rpc::rpc_provider::tests::FakeReplicationRpc;
use oxia_db::kvstore::{self, GetBuf, StoreEnv};
use oxia_db::tests::{OnDisk, output};
use oxia_db::tests::{put, puts};
use oxia_db::{Db, NoOpCallback};
use oxia_dsdp::controller::statemachine::apply_log_entry;
use oxia_dsdp::controller::statemachine::tests::write_entry;
use oxia_wal::{self as wal, CommitOffsetProvider, INVALID_OFFSET, Wal};

mod close;
pub(crate) mod fixtures;
mod host;
mod metrics;
mod options;
mod replication;
mod security;
mod start;
